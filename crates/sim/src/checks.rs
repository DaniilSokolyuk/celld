//! The oracle.
//!
//! The world tells the checker facts as they happen: a claim applied at the
//! bucket, a runtime started, a response released, a database restored. The
//! checker keeps the few records it needs (ghost state no node can see) and
//! tests each property when its fact arrives. The shell never decides
//! whether something is a violation: every property lives in this file,
//! or, when its facts are the fleet's state at a moment (which cells a
//! process serves, what it holds open), in `world/judges.rs`, which picks
//! out those facts and their thresholds and hands each hit here.
//!
//! Some properties are only *watched*: a hit is recorded in
//! `Outcome::watched` but never fails a run. A property starts there, and is
//! enforced only once every hit a sweep finds traces to a bug in the core
//! rather than in the simulation or in the property itself.

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::Epoch;

use crate::store::Store;
use crate::WriteId;

mod contract;
mod epochs;
mod ledger;
mod takeover;

pub use takeover::{Cause, Judged};

/// What used a cell last, if it was its alarm (`Checker::slept_early`).
pub const AN_ALARM: &str = "an alarm";

/// One broken property, with when it broke.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub at_ms: u64,
    pub kind: &'static str,
    pub detail: String,
    /// The documented fault that explains it, if the judge found one.
    pub cause: Option<Cause>,
}

/// What an output that left a cell revealed: the cell's database as its
/// handler saw it, the write it committed, if any, and when its client sent
/// the request.
pub struct Reveal {
    pub cell: String,
    pub epoch: Epoch,
    /// The handler's write and its position.
    pub committed: Option<(WriteId, u64)>,
    pub seen: Vec<WriteId>,
    pub sent_at: u64,
}

/// Where a judge reports its hits on watched properties at one instant.
struct Hits<'a> {
    at_ms: u64,
    watched: &'a mut Vec<Violation>,
    keys: &'a mut BTreeSet<(&'static str, String)>,
}

impl Hits<'_> {
    /// Record a hit, once per kind and `subject`. A judge that runs at
    /// every step hits the same subject again and again, so the detail is
    /// written only for the hit that is recorded.
    fn hit(&mut self, kind: &'static str, subject: String, detail: impl FnOnce() -> String) {
        if self.keys.insert((kind, subject)) {
            self.watched.push(Violation {
                at_ms: self.at_ms,
                kind,
                detail: detail(),
                cause: None,
            });
        }
    }
}

/// The rows of a cell epoch on the disk of a follower whose machine is still
/// in the fleet, when a loss is declared.
pub struct Kept<'a> {
    pub cell: &'a str,
    pub epoch: Epoch,
    pub rows: &'a [WriteId],
    /// The follower did not answer, and its grace was over.
    pub given_up: bool,
}

#[derive(Default)]
pub struct Checker {
    /// Every ownership claim the bucket applied: (cell, epoch, node). A
    /// claim stays here after a later epoch supersedes it; the record says
    /// a node once won this epoch, not that it still owns the cell.
    claims: BTreeSet<(String, Epoch, String)>,
    /// The one process (`node#incarnation`) that ran each cell epoch, and
    /// the one that uploaded into its prefix. A process, not a node: a
    /// restarted process is a different writer from the one that died, and
    /// the dead one can still have an upload on the wire.
    runtimes: BTreeMap<(String, Epoch), String>,
    uploaders: BTreeMap<(String, Epoch), String>,
    /// Each clean-reload process, and the preserved one it took over from.
    /// The two are one writer: they share the node's database files.
    predecessors: BTreeMap<String, String>,
    /// What each cell epoch's database held when a node opened it. The
    /// newest open of an epoch wins, so a crashed epoch's reopen counts.
    opened: BTreeMap<(String, Epoch), BTreeSet<WriteId>>,
    /// Every write a client was told succeeded: (cell, epoch, write).
    acked: BTreeSet<(String, Epoch, WriteId)>,
    /// Every alarm handler's commit the output gate proved: (cell, epoch,
    /// write). No client hears of it, but the core acts on it as durable:
    /// it settles the alarm, and deletes the consumed alarm's wake entry.
    handler_proven: BTreeSet<(String, Epoch, WriteId)>,
    /// The acknowledged writes whose handler's own answer told its client:
    /// (cell, write). Only the answer waits for the arm gate.
    answered: BTreeSet<(String, WriteId)>,
    /// Each cell's acknowledged writes, with the instant each client heard.
    acked_at: BTreeMap<String, Vec<(u64, WriteId)>>,
    /// Every database that ever ran each cell epoch, as the list of writes
    /// it held: what it opened with, then each commit. A restore must
    /// produce a state one of them actually passed through.
    lineages: BTreeMap<(String, Epoch), Vec<Vec<WriteId>>>,
    /// The newest epoch the bucket ever recorded for each cell.
    newest_epoch: BTreeMap<String, Epoch>,
    /// When the bucket first applied a claim of each cell epoch.
    claimed_at: BTreeMap<(String, Epoch), u64>,
    /// The process that first restored each cell epoch.
    restorers: BTreeMap<(String, Epoch), String>,
    /// Each process's core, as its shell has seen it (`contract.rs`).
    cores: BTreeMap<String, contract::Core>,
    /// The longest database of each cell epoch the bucket ever held, in
    /// its prefix or in a bundle a recovery can drain, deleted since or
    /// not: what the bucket proved durable.
    held: BTreeMap<(String, Epoch), Vec<WriteId>>,
    /// When each cell epoch's prefix first held each length: index `n` is
    /// the instant it reached `n + 1` writes.
    durable_at: BTreeMap<(String, Epoch), Vec<u64>>,
    /// The last instant a process's ownership read found the record naming
    /// it at a cell epoch: (process, cell, epoch).
    verified_at: BTreeMap<(String, String, Epoch), u64>,
    /// The followers of each log epoch of each process's log.
    ensembles: BTreeMap<String, Vec<Vec<usize>>>,
    /// The longest database of each cell epoch each follower ever fsynced
    /// for a leader process: (leader, follower, cell, epoch).
    fsynced: BTreeMap<(String, usize, String, Epoch), Vec<WriteId>>,
    /// Acknowledged writes that only the process's fleet held when they
    /// were acknowledged: (process, cell, epoch, write). A declared loss of
    /// that process's log may lose them, and nothing else.
    fleet_acked: BTreeSet<(String, String, Epoch, WriteId)>,
    pub violations: Vec<Violation>,
    /// The first call each alarm installation's handler released, by the
    /// cell and the write that set the alarm: the commit that consumed it,
    /// and the process that ran it.
    alarm_calls: BTreeMap<(String, WriteId), (WriteId, String)>,
    /// Every wake entry the bucket ever took: (cell, due instant).
    wakes: BTreeSet<(String, i64)>,
    /// Hits on watched properties, the first per kind and subject.
    pub watched: Vec<Violation>,
    takeovers: takeover::Takeovers,
    watched_keys: BTreeSet<(&'static str, String)>,
}

impl Checker {
    /// The longest database of the cell epoch the bucket ever held.
    pub fn held(&self, cell: &str, epoch: Epoch) -> &[WriteId] {
        (self.held.get(&(cell.to_string(), epoch))).map_or(&[], Vec::as_slice)
    }

    /// The cell's newest database the bucket ever held, in a prefix or a
    /// bundle: what a fold or a recovery restores.
    pub fn newest_held(&self, cell: &str) -> Option<(Epoch, &[WriteId])> {
        (self.held)
            .range((cell.to_string(), 0)..=(cell.to_string(), Epoch::MAX))
            .rev()
            .find(|(_, writes)| !writes.is_empty())
            .map(|((_, epoch), writes)| (*epoch, writes.as_slice()))
    }

    fn violation(&mut self, at_ms: u64, kind: &'static str, detail: String) {
        self.explained(at_ms, kind, detail, None);
    }

    fn explained(&mut self, at_ms: u64, kind: &'static str, detail: String, cause: Option<Cause>) {
        self.violations.push(Violation {
            at_ms,
            kind,
            detail,
            cause,
        });
    }

    /// Record a hit on a watched property, once per `subject`.
    fn watch(&mut self, at_ms: u64, kind: &'static str, subject: String, detail: String) {
        self.hits(at_ms).hit(kind, subject, || detail);
    }

    fn hits(&mut self, at_ms: u64) -> Hits<'_> {
        Hits {
            at_ms,
            watched: &mut self.watched,
            keys: &mut self.watched_keys,
        }
    }

    #[cfg(test)]
    fn watched_kinds(&self) -> Vec<&'static str> {
        assert!(self.violations.is_empty(), "these are watched");
        self.watched.iter().map(|hit| hit.kind).collect()
    }

    /// **An alarm runs once at a time.** The core fired the alarm of `cell`
    /// while a handler that it had fired there before still runs, in the
    /// shell and not only by the core's books (denoland/celld#256).
    pub fn alarm_copies(&mut self, t: u64, who: &str, cell: &str, first: u64, second: u64) {
        self.violation(
            t,
            "alarm-copies",
            format!(
                "{who} fired {cell}'s alarm (operation {second}) beside the handler of \
                 operation {first}, which still runs"
            ),
        );
    }

    /// **A rolling update loses nothing**, not even as a declared loss: one
    /// pod goes at a time, and the next one only when the fleet is ready.
    /// Only watched when a pod can die without a drain: the next one to go is
    /// then a second failure.
    pub fn lost_in_rollout(&mut self, t: u64, who: &str, lost: u64, drained: bool) {
        let detail =
            format!("the declared loss of {who}'s log forgave {lost} acknowledged write(s)");
        match drained {
            true => self.violation(t, "rollout-loss", detail),
            false => self.watch(t, "loss-after-kill", who.to_string(), detail),
        }
    }

    /// Watched: **an eviction that releases, releases.** The record names no
    /// node soon after the operator heard of the eviction, or a newer epoch.
    pub fn release_not_written(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch) {
        self.watch(
            t,
            "release-not-written",
            format!("{who} {cell} {epoch}"),
            format!("{who} evicted {cell} with a release, and still owns it at epoch {epoch}"),
        );
    }

    /// Watched: **donors hand off one at a time.** Two processes began
    /// handing cells off, each under a claim on the drain token of its own.
    pub fn donors_overlap(&mut self, t: u64, who: &str, other: &str) {
        self.watch(
            t,
            "donors-overlap",
            format!("{who} {other}"),
            format!("{who} began handing off under the drain token while {other} still was"),
        );
    }

    /// Watched: **a fresh node becomes ready.** In a quiet fleet that the
    /// bucket shows settled, the readiness gate stayed shut.
    pub fn ready_stuck(&mut self, t: u64, who: &str, settled_ms: u64) {
        self.watch(
            t,
            "ready-stuck",
            who.to_string(),
            format!("{who} is still unready {settled_ms} ms after the fleet settled"),
        );
    }

    /// The handler of `write` of `cell` answered its client that it
    /// succeeded: not a `fetch()` it made, and not an error.
    pub fn answer_acknowledged(&mut self, cell: &str, write: WriteId) {
        self.answered.insert((cell.to_string(), write));
    }

    /// Whether the handler of `write` of `cell` answered its client that it
    /// succeeded. A `fetch()` the handler made may have revealed it sooner.
    pub fn answered(&self, cell: &str, write: WriteId) -> bool {
        self.answered.contains(&(cell.to_string(), write))
    }

    /// The output gate proved alarm handler `who`'s commit `write`: through
    /// the fleet, or through the bucket and an ownership read.
    pub fn handler_commit_proven(
        &mut self,
        who: &str,
        cell: &str,
        epoch: Epoch,
        write: WriteId,
        fleet: bool,
    ) {
        self.handler_proven.insert((cell.to_string(), epoch, write));
        if fleet && !self.held(cell, epoch).contains(&write) {
            let key = (who.to_string(), cell.to_string(), epoch, write);
            self.fleet_acked.insert(key);
        }
    }

    /// Watched: **an acknowledged alarm stays discoverable.** Cleanup
    /// deletes only older installations or a proven consumed one, and
    /// retires an armed one only behind a confirmed replacement
    /// (`docs/guarantees.md`). So whenever the alarm a restore would load
    /// was set by a write whose handler answered its client, a wake entry
    /// due by its time stands in the bucket.
    pub fn alarm_undiscoverable(&mut self, t: u64, cell: &str, write: WriteId, at_ms: i64) {
        self.watch(
            t,
            "alarm-undiscoverable",
            format!("{cell} {write}"),
            format!(
                "{cell}'s durable alarm at {at_ms}, set by acknowledged write {write}, has no \
                 wake entry due by then"
            ),
        );
    }

    /// Watched: **a handoff ends at a claim.** A peer answers a donor that
    /// it accepted a cell only once its own node's claim installed the
    /// epoch it names. Owner records name nodes, so a restarted process
    /// holds what an earlier process on its node claimed.
    pub fn handoff_accepted(&mut self, t: u64, who: &str, node: &str, cell: &str, epoch: Epoch) {
        let key = (cell.to_string(), epoch, node.to_string());
        if !self.claims.contains(&key) {
            self.watch(
                t,
                "unclaimed-handoff",
                format!("{who} {cell} {epoch}"),
                format!(
                    "{who} accepted a handoff of {cell} at epoch {epoch} without {node}'s claim"
                ),
            );
        }
    }

    /// Watched: **a resume never follows a takeover.** A clean reload opens
    /// its predecessor's file without reading the owner record
    /// (`docs/guarantees.md`). That is safe only while the record still
    /// names this node at the file's epoch.
    pub fn resumed(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, owner: String) {
        self.watch(
            t,
            "resumed-superseded",
            format!("{who} {cell}"),
            format!("{who} resumed {cell} epoch {epoch} while the owner record names {owner}"),
        );
    }

    /// **An acknowledged alarm outlives its process.** The arm gate holds a
    /// response until a wake entry covers the alarm (README), so when a
    /// process dies, every alarm whose handler answered its client must have
    /// a wake entry due by its time. Its `fetch()`es are not held, as in
    /// production, so a third party may learn of the alarm sooner.
    pub fn died_uncovered(&mut self, t: u64, who: &str, cell: &str, write: WriteId) {
        self.violation(
            t,
            "crash-uncovered-alarm",
            format!(
                "{who} died holding {cell}'s alarm, set by acknowledged write {write}, with no \
                 wake entry due by then"
            ),
        );
    }

    /// Watched: **alarms survive the fleet.** After the audit's full
    /// restart, the fresh node must still fire every overdue durable alarm:
    /// the waker wakes cells whose owner has stopped (README).
    pub fn audit_alarm_unfired(&mut self, t: u64, cell: &str, overdue_ms: i64) {
        self.watch(
            t,
            "audit-alarm-not-fired",
            cell.to_string(),
            format!("{cell}'s durable alarm is still armed {overdue_ms} ms after it came due"),
        );
    }

    /// Watched: **a draining node claims nothing.** A draining ingress
    /// refuses new ownership of an unowned cell or another node's
    /// (`docs/guarantees.md`). Judged when the claim applies, for a claim
    /// sent once the shutdown had begun: one sent before can land after.
    pub fn claimed_during_shutdown(&mut self, t: u64, who: &str, cell: &str, detail: String) {
        self.watch(
            t,
            "claim-during-shutdown",
            format!("{who} {cell}"),
            format!("{who} took {cell} with a claim sent while {detail}"),
        );
    }

    /// Watched: **a deploy finishes.** After `max_age_ms`, celld forces a
    /// resident cell onto the new generation (README).
    pub fn deploy_stuck(&mut self, t: u64, who: &str, cell: &str, detail: String) {
        self.watch(
            t,
            "deploy-stuck",
            format!("{who} {cell}"),
            format!("{who} still runs {cell} {detail}"),
        );
    }

    /// Watched: **a released record leaves no tail behind.** An epoch that
    /// ended without its final upload leaves acknowledged writes only this
    /// process's next restore folds; a peer that adopts a released record
    /// restores without them.
    pub fn released_with_tail(&mut self, t: u64, who: &str, cell: &str, epochs: &[Epoch]) {
        self.watch(
            t,
            "released-with-tail",
            format!("{who} {cell}"),
            format!(
                "{who} released {cell}'s record holding its unfolded tail of epochs {epochs:?}"
            ),
        );
    }

    /// Watched: **a released cell is closed.** The core releases a cell's
    /// owner record only once its runtime has stopped and its database is
    /// proven and closed, or was never opened: a peer adopts the record at
    /// once, and restores from the bucket alone.
    pub fn released_open(&mut self, t: u64, who: &str, cell: &str, open: Epoch) {
        self.watch(
            t,
            "released-open",
            format!("{who} {cell}"),
            format!("{who} released {cell}'s record with epoch {open}'s database open"),
        );
    }

    /// Watched: **a dormant cell holds no open database.** Nothing closes
    /// one the core no longer runs: it holds memory and a restart lists it
    /// live.
    pub fn dormant_open(&mut self, t: u64, who: &str, cell: &str, open: Epoch, dormant: Epoch) {
        self.watch(
            t,
            "dormant-replica-open",
            format!("{who} {cell} {open}"),
            format!(
                "{who} holds {cell} dormant at epoch {dormant} with epoch {open}'s database open"
            ),
        );
    }

    /// **An idle cell is given back.** celld removes a cell from
    /// memory after `CELLD_IDLE_EVICT_S` without use (README).
    pub fn idle_kept(&mut self, t: u64, who: &str, cell: &str, idle_ms: u64) {
        self.fail_once(t, "idle-not-evicted", format!("{who} {cell}"), || {
            format!("{who} still holds {cell}, unused for {idle_ms} ms")
        });
    }

    /// Watched: a cell stayed for longer than its time, because slow or failing stops
    /// held every place for evictions or a long turn ran in its isolate. One hit for each five
    /// seconds, so that a sweep shows the longest wait.
    pub fn idle_waits(&mut self, t: u64, who: &str, cell: &str, unused_ms: u64) {
        self.watch(
            t,
            "idle-waits-for-a-place",
            format!("{who} {cell} {}", unused_ms / 5_000),
            format!("{who} holds {cell}, unused for {unused_ms} ms, and could not evict it"),
        );
    }

    /// **An alarm has its wake entry.** Without one the cell never leaves memory, and if
    /// the node dies nobody finds the alarm.
    pub fn without_entry(&mut self, t: u64, who: &str, cell: &str, at_ms: i64, waited: u64) {
        self.fail_once(t, "alarm-without-entry", format!("{who} {cell}"), || {
            format!("{who} runs {cell} with an alarm at {at_ms} and no entry for {waited} ms")
        });
    }

    /// Watched: **memory pressure is relieved.** A node over its memory
    /// ceiling (`CELLD_MAX_RSS_MB`) sheds cells until it is back below its
    /// resume line, and admits cells again.
    pub fn memory_kept(&mut self, t: u64, who: &str, bytes: u64, shedding_ms: u64) {
        self.watch(
            t,
            "memory-not-relieved",
            who.to_string(),
            format!("{who} has shed for {shedding_ms} ms and still holds {bytes} bytes"),
        );
    }

    /// Watched: **an outbound socket closes when its cell moves**
    /// (`docs/limitations.md`): none stays open on a process whose runtime
    /// of the cell has stopped.
    pub fn socket_outlived(&mut self, t: u64, who: &str, cell: &str, websocket: u64) {
        self.watch(
            t,
            "socket-outlives-runtime",
            format!("{who} {websocket}"),
            format!(
                "{who} keeps outbound socket {websocket} of {cell} open after its runtime stopped"
            ),
        );
    }

    /// Process `who` opened a log that `ensemble` follows, or reopened it
    /// at a new log epoch.
    pub fn log_opened(&mut self, who: &str, ensemble: &[usize]) {
        let ensembles = self.ensembles.entry(who.to_string()).or_default();
        ensembles.push(ensemble.to_vec());
    }

    /// Watched: **the fleet proves only what the current ensemble holds.**
    /// `who`'s log proved `proved` of a cell epoch through the fleet: every
    /// follower of its newest log epoch must have fsynced it. A proof
    /// backed by an earlier ensemble rests on copies its members drop.
    pub fn fleet_proof(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, proved: &[WriteId]) {
        let current = self.ensembles.get(who).and_then(|e| e.last());
        let backed = current.is_some_and(|ensemble| {
            ensemble.iter().all(|&f| {
                let key = (who.to_string(), f, cell.to_string(), epoch);
                (self.fsynced.get(&key)).is_some_and(|held| held.starts_with(proved))
            })
        });
        if !backed {
            self.watch(
                t,
                "fleet-proof-unbacked",
                format!("{who} {cell}"),
                format!(
                    "{who} proved {} writes of {cell} epoch {epoch} through a fleet whose \
                     current followers did not all fsync them",
                    proved.len()
                ),
            );
        }
    }

    /// Watched: **the activation fence.** A recovery or a fold read the
    /// record of `who`'s log at `log_epoch` as having no fleet acks, though
    /// the fleet proved writes at that epoch. Reading it so, a recovery
    /// seals what it gathered as if nothing had been acknowledged, and a
    /// fold trusts an incomplete follower (`LiveLogTransitions::activate`).
    pub fn credit_unactivated(&mut self, t: u64, who: &str, log_epoch: u64) {
        self.watch(
            t,
            "credit-before-activation",
            format!("{who} {log_epoch}"),
            format!(
                "a recovery or fold read {who}'s log record at log epoch {log_epoch} as having \
                 no fleet acks, though the fleet proved writes at it"
            ),
        );
    }

    /// Watched: **bundle GC deletes only covered rows.** A deleted bundle
    /// of `session` carried acknowledged writes of a cell epoch that the
    /// per-cell layout does not hold (`bundle_deletable`): no fold or
    /// recovery can restore them from the bucket any more.
    pub fn bundle_deleted(
        &mut self,
        t: u64,
        session: &str,
        cell: &str,
        epoch: Epoch,
        lost: &[WriteId],
    ) {
        if let Some(first) = lost.first() {
            self.watch(
                t,
                "bundle-deleted-uncovered",
                format!("{session} {cell} {epoch}"),
                format!(
                    "a bundle of {session} was deleted holding {} acknowledged write(s) of \
                     {cell} epoch {epoch} that no per-cell prefix holds, first {first}",
                    lost.len()
                ),
            );
        }
    }

    /// Watched: **a bundle credits only what the bucket holds.** `who`
    /// credited `len` writes of a cell epoch to a bundle: the bucket must
    /// hold them, in a prefix or a bundle a recovery can still drain. One
    /// that landed after its session was sealed holds nothing.
    pub fn bundle_credited(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, len: usize) {
        let held = self.held(cell, epoch).len();
        if held < len {
            self.watch(
                t,
                "bundle-credit-unheld",
                format!("{who} {cell}"),
                format!(
                    "{who} credited {len} writes of {cell} epoch {epoch} to a bundle, \
                     but the bucket holds {held}"
                ),
            );
        }
    }

    /// **A stop seals no row away.** `who` sealed its own log, so nobody reads
    /// its bundles again: the per-cell layout must hold every row of them.
    pub fn sealed_over_bundle(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch) {
        self.violation(
            t,
            "sealed-over-bundle",
            format!("{who} sealed its log, and only a bundle holds rows of {cell} epoch {epoch}"),
        );
    }

    /// Watched: **a degraded log reopens.** In a quiet fleet, once the
    /// bucket holds everything it shipped and a peer could follow it, a
    /// degraded log reopens at the next log epoch within a few maintain
    /// ticks (`maintain`).
    pub fn reopen_stuck(&mut self, t: u64, who: &str, stalled_ms: u64) {
        self.watch(
            t,
            "reopen-stuck",
            who.to_string(),
            format!("{who}'s log stayed degraded {stalled_ms} ms with a peer to recruit"),
        );
    }

    /// Watched: **no zombie process.** In a quiet fleet, a process that is
    /// up holds its node lease, or halts: a node whose lease expired fences
    /// itself and exits (`docs/guarantees.md`), and one that never got a
    /// lease keeps asking for one.
    pub fn zombie(&mut self, t: u64, who: &str, unauthoritative_ms: u64) {
        self.watch(
            t,
            "zombie-process",
            who.to_string(),
            format!("{who} has held no node lease for {unauthoritative_ms} ms and runs on"),
        );
    }

    /// Watched: **an alarm fires only when due.** The core asks for a
    /// handler only when the database it fires on holds an armed alarm
    /// due by the node's own clock. `detail` says what the database held.
    pub fn alarm_not_due(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, detail: String) {
        self.watch(
            t,
            "alarm-not-due",
            format!("{who} {cell} {epoch}"),
            format!("{who} fired {cell}'s alarm at epoch {epoch}, but {detail}"),
        );
    }

    /// Watched: **every operation resolves.** In a quiet fleet, an output
    /// held at the gate, a request running here, or an alarm handler is
    /// answered within the operation deadline and some slack, as long as
    /// its process lives (`operation_deadline_ms`).
    pub fn unresolved(&mut self, t: u64, who: &str, what: String, open_ms: u64) {
        self.watch(
            t,
            "unresolved",
            format!("{who} {what}"),
            format!("{who}'s {what} is still unanswered after {open_ms} ms"),
        );
    }

    /// Watched: **an alarm's call goes out once across the fleet.** An
    /// alarm handler's call to a third party leaves only once the commit
    /// that consumed the alarm is durable, and every later restore loads
    /// that consumption, so no other run of a handler for the same
    /// installation (set by `set_by`) can release one: not on this node,
    /// and not on the node that takes the cell over. A declared loss that
    /// forgives the consuming commit forgives the repeat too.
    pub fn alarm_call_released(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        set_by: WriteId,
        commit: WriteId,
    ) {
        let key = (cell.to_string(), set_by);
        let (first, by) = (self.alarm_calls)
            .entry(key)
            .or_insert_with(|| (commit, who.to_string()))
            .clone();
        if first != commit {
            self.watch(
                t,
                "alarm-call-repeated",
                format!("{cell} {set_by}"),
                format!(
                    "{who} released a call of {cell}'s alarm set by {set_by}, consumed by \
                     {commit}, after {by} released one consumed by {first}"
                ),
            );
        }
    }

    /// The bucket took a wake entry for `cell` due at `at_ms`.
    pub fn wake_landed(&mut self, cell: &str, at_ms: i64) {
        self.wakes.insert((cell.to_string(), at_ms));
    }

    /// Whether the bucket ever took a wake entry for `cell` due at `at_ms`.
    pub fn wake_ever_landed(&self, cell: &str, at_ms: i64) -> bool {
        self.wakes.contains(&(cell.to_string(), at_ms))
    }

    /// Whether the output gate proved an alarm handler's commit `write`.
    pub fn handler_proved(&self, cell: &str, write: WriteId) -> bool {
        (self.handler_proven.iter()).any(|(c, _, w)| c == cell && *w == write)
    }

    /// Watched: **a handler's re-arm stays discoverable**, as an
    /// acknowledged alarm does (`alarm-undiscoverable`, and
    /// `crash-uncovered-alarm` at a death): the core settles a proven
    /// re-arm as durable, so cleanup may retire its entries no more than a
    /// client's. `dying` names the process whose death left it uncovered.
    /// Unlike a client's, a re-arm's arm gate tells nobody when its entry
    /// write fails, so while its owner lives only an entry that landed and
    /// went counts.
    pub fn rearm_undiscoverable(
        &mut self,
        t: u64,
        dying: Option<&str>,
        cell: &str,
        write: WriteId,
        at_ms: i64,
    ) {
        let at = dying.map_or(String::new(), |who| format!(" as {who} dies"));
        self.watch(
            t,
            "rearm-undiscoverable",
            format!("{cell} {write}"),
            format!(
                "{cell}'s durable alarm at {at_ms}, re-armed by proven handler write {write}, \
                 has no wake entry due by then{at}"
            ),
        );
    }

    /// A follower fsynced a cell epoch's database for leader `who`.
    pub fn follower_fsynced(
        &mut self,
        who: &str,
        follower: usize,
        cell: &str,
        epoch: Epoch,
        content: &[WriteId],
    ) {
        let key = (who.to_string(), follower, cell.to_string(), epoch);
        let held = self.fsynced.entry(key).or_default();
        if content.len() > held.len() {
            *held = content.to_vec();
        }
    }

    /// Whether every follower of one log epoch of `who`'s log has fsynced
    /// `seen`, write for write, at this cell epoch. Such a write needs no
    /// ownership read: a takeover recovers the log first, and recovery
    /// seals each follower before it gathers what they hold; a reopen first
    /// puts what the old epoch shipped in the bucket.
    fn fleet_holds(&self, who: &str, cell: &str, epoch: Epoch, seen: &[WriteId]) -> bool {
        let mut ensembles = self.ensembles.get(who).into_iter().flatten();
        ensembles.any(|ensemble| {
            ensemble.iter().all(|&f| {
                let key = (who.to_string(), f, cell.to_string(), epoch);
                self.fsynced
                    .get(&key)
                    .is_some_and(|held| held.starts_with(seen))
            })
        })
    }

    /// Recovery found every follower of `who`'s log gone with its disk and
    /// declared a bounded loss, as production may; or `who`'s own fold of
    /// `only_cell` did, once no answer could change. The acknowledged writes
    /// only that log held, of that cell when one is named, and the bucket
    /// still lacks, are gone; forget them, so no later check expects them.
    /// Returns how many.
    ///
    /// Watched: **a loss is declared only for writes that are gone.** A
    /// forgiven write that a follower disk of a machine still in the fleet
    /// holds (`on_disk`) was not lost; the declaration hid it.
    pub fn declare_loss(
        &mut self,
        t: u64,
        who: &str,
        only_cell: Option<&str>,
        on_disk: &[Kept<'_>],
    ) -> u64 {
        let lost: Vec<(String, Epoch, WriteId)> = self
            .fleet_acked
            .iter()
            .filter(|(w, cell, _, _)| w == who && only_cell.is_none_or(|only| only == cell))
            .filter(|(_, cell, epoch, write)| !self.held(cell, *epoch).contains(write))
            .map(|(_, cell, epoch, write)| (cell.clone(), *epoch, *write))
            .collect();
        for (cell, epoch, write) in &lost {
            // The disk of a follower that was away for the whole grace can
            // still come back: that is the price of the bound, and a kind of
            // its own.
            let holders = (on_disk.iter())
                .filter(|kept| kept.cell == cell && kept.epoch == *epoch)
                .filter(|kept| kept.rows.contains(write));
            let given_up = holders.map(|kept| kept.given_up).min();
            if let Some(given_up) = given_up {
                let kind = match given_up {
                    true => "loss-past-grace",
                    false => "unjustified-loss",
                };
                self.watch(
                    t,
                    kind,
                    format!("{who} {cell}"),
                    format!(
                        "{who}'s declared loss forgave write {write} of {cell} epoch {epoch}, \
                         which a follower disk still holds"
                    ),
                );
            }
            self.acked.remove(&(cell.clone(), *epoch, *write));
            self.handler_proven.remove(&(cell.clone(), *epoch, *write));
            // A consumption the loss forgave may fire again.
            (self.alarm_calls).retain(|(c, _), (first, _)| c != cell || first != write);
            if let Some(acks) = self.acked_at.get_mut(cell) {
                acks.retain(|(_, w)| w != write);
            }
        }
        lost.len() as u64
    }

    /// The bucket now holds `len` writes in this cell epoch's prefix.
    /// The bucket holds `content` of a cell epoch: an upload landed in its
    /// prefix, or a bundle a recovery can still drain carried it.
    pub fn bucket_holds(&mut self, t: u64, cell: &str, epoch: Epoch, content: &[WriteId]) {
        let key = (cell.to_string(), epoch);
        let held = self.held.entry(key).or_default();
        if content.len() > held.len() {
            *held = content.to_vec();
        }
        let len = held.len();
        let times = self
            .durable_at
            .entry((cell.to_string(), epoch))
            .or_default();
        while times.len() < len {
            times.push(t);
        }
    }

    /// A process's ownership read found the record naming it at `epoch`.
    pub fn ownership_read(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch) {
        let key = (who.to_string(), cell.to_string(), epoch);
        self.verified_at.insert(key, t);
    }

    /// A database committed `write` on the lineage `replica_opened` named.
    pub fn committed(&mut self, cell: &str, epoch: Epoch, lineage: usize, write: WriteId) {
        let key = (cell.to_string(), epoch);
        self.lineages.get_mut(&key).expect("opened")[lineage].push(write);
    }

    /// **No runtime without its own claim.** A node may run a cell at an
    /// epoch only if its own compare-and-swap installed that epoch. Anything
    /// else means two nodes can believe they own the same epoch.
    ///
    /// It is also one half of **one writer per epoch**: only one node ever
    /// runs a cell epoch, and only one ever uploads into its prefix. Two
    /// would be two histories of the cell under one name, and a restore
    /// would read whichever it found.
    pub fn runtime_started(&mut self, t: u64, node: &str, who: &str, cell: &str, epoch: Epoch) {
        let writer = self.writer(who);
        if let Some(first) = first_writer(&mut self.runtimes, &writer, cell, epoch) {
            self.violation(
                t,
                "two-writers",
                format!("{who} ran {cell} epoch {epoch}, which {first} already ran"),
            );
        }
        let key = (cell.to_string(), epoch, node.to_string());
        if !self.claims.contains(&key) {
            self.violation(
                t,
                "unclaimed-runtime",
                format!("{node} started {cell} epoch {epoch} without an applied claim of its own"),
            );
        }
    }

    /// Watched: **epoch GC never deletes a restore's base.** Epoch GC is
    /// about to delete `epoch` of `cell`, and `base` is the epoch a restore
    /// of the cell would read now.
    pub fn epoch_deleted(&mut self, t: u64, cell: &str, epoch: Epoch, chain: &[Epoch]) {
        if chain.contains(&epoch) {
            self.watch(
                t,
                "base-deleted",
                format!("{cell}/{epoch}"),
                format!("epoch GC deleted {cell} epoch {epoch}, in the chain a restore reads"),
            );
        }
    }

    /// Watched: **every cell with objects restores.** A restore, or bundle
    /// GC judging a deleted bundle, listed objects for `cell` but found no
    /// chain down to its first position:
    /// something deleted the base the epochs above continue, or never
    /// wrote it. The core then never serves the cell again.
    pub fn unrestorable(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch) {
        self.watch(
            t,
            "unrestorable",
            format!("{cell}/{epoch}"),
            format!("{who} found no chain to the first position for {cell} at epoch {epoch}"),
        );
    }

    /// An upload landed in the prefix of `cell` epoch `epoch`: the other
    /// half of **one writer per epoch**. Checked when the upload lands, not
    /// when it is sent, because a node that lost the cell can still have an
    /// upload on the wire.
    pub fn upload_applied(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch) {
        let writer = self.writer(who);
        if let Some(first) = first_writer(&mut self.uploaders, &writer, cell, epoch) {
            self.violation(
                t,
                "two-writers",
                format!("{who} uploaded into {cell} epoch {epoch}, which {first} already wrote"),
            );
        }
    }

    /// **An eviction that evicted left nothing running.** When the core
    /// tells an operator a cell was evicted, the node no longer serves it.
    pub fn evicted(&mut self, t: u64, who: &str, cell: &str, serving: bool) {
        if serving {
            self.violation(
                t,
                "evicted-but-serving",
                format!("{who} reported {cell} evicted with its runtime still published"),
            );
        }
    }

    /// A preserved process `old` handed its epochs to its replacement
    /// `new`, which resumes them in place. The two count as one writer, so
    /// `new` may run and upload into `old`'s epochs, and an upload `old` left
    /// on the wire may still land.
    pub fn reloaded(&mut self, old: &str, new: &str) {
        self.predecessors.insert(new.to_string(), old.to_string());
    }

    /// The first process of `who`'s chain of clean reloads.
    fn writer(&self, who: &str) -> String {
        let mut who = who;
        while let Some(old) = self.predecessors.get(who) {
            who = old;
        }
        who.to_string()
    }

    /// **An open transport pins its cell.** A regular or outbound WebSocket
    /// cannot move with ownership, so the core must not evict a cell that
    /// holds one open; a handoff closes them first.
    pub fn evicting(&mut self, t: u64, who: &str, cell: &str, pinned: bool) {
        if pinned {
            self.violation(
                t,
                "evicted-pinned",
                format!("{who} evicted {cell} with a regular or outbound WebSocket open"),
            );
        }
    }

    /// **An evicted alarm can be found.** A cell given up with an armed
    /// alarm must have a wake entry for it in the bucket, or no node will
    /// wake it when it comes due.
    pub fn evicted_uncovered(&mut self, t: u64, who: &str, cell: &str) {
        self.violation(
            t,
            "uncovered-alarm",
            format!("{who} evicted {cell} with an armed alarm and no wake entry due by then"),
        );
    }

    /// **Every durable alarm fires.** Once faults heal, an alarm the bucket
    /// holds is fired and consumed soon after it comes due.
    pub fn alarm_unfired(&mut self, t: u64, cell: &str, overdue_ms: i64) {
        self.violation(
            t,
            "alarm-not-fired",
            format!("{cell}'s durable alarm is still armed {overdue_ms} ms after it came due"),
        );
    }

    /// **A cell that somebody waits for does not leave.** An eviction stops only a
    /// cell without work and without demand (`begin_eviction`, `cancel_eviction`).
    pub fn evicted_while_waiting(&mut self, t: u64, who: &str, cell: &str, what: &str) {
        let detail = format!("{who} stopped {cell} for an eviction while {what}");
        self.violation(t, "evicted-while-waiting", detail);
    }

    /// **Work after an answer is not cut by the idle time.** Each piece holds its cell
    /// for a limited time from its start. Pressure, a deployment, a stop and an operator
    /// do not wait for it.
    pub fn work_cut_by_sleep(&mut self, t: u64, who: &str, cell: &str, what: &str) {
        let detail = format!("{who} let {cell} fall asleep while {what}");
        self.violation(t, "work-cut-by-sleep", detail);
    }

    /// **Code whose instance is gone reaches nobody**, also when its cell has started again
    /// at the same epoch, after a swap or a stop that was taken back.
    pub fn dead_call(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, runs: Option<Epoch>) {
        let detail = format!(
            "{who} released a call of a stopped instance of {cell} epoch {epoch}, while {runs:?} runs"
        );
        self.violation(t, "dead-call", detail);
    }

    /// **The stops of one isolate do not hold back the others.**
    /// Every place for an eviction is taken by a stop that waits for a long turn, and a
    /// cell of another isolate that is idle stays in memory.
    pub fn evictions_held(&mut self, t: u64, who: &str, cell: &str, idle_ms: u64) {
        self.fail_once(t, "evictions-held-by-a-turn", who.to_string(), || {
            format!("{who} keeps {cell}, idle for {idle_ms} ms, behind stops that wait for a turn")
        });
    }

    /// **Every request ends.** A client that waits hears something, if only an error.
    pub fn request_lost(&mut self, t: u64, op: u64, cell: &str, waited: u64, bound: u64) {
        self.fail_once(t, "request-lost", format!("{op}"), || {
            format!("request {op} for {cell} has no answer after {waited} ms, and {bound} suffice")
        });
    }

    /// **An alarm is on time**, also when its cell sleeps.
    pub fn alarm_late(&mut self, t: u64, cell: &str, at_ms: i64, late: u64, bound: u64) {
        self.fail_once(t, "alarm-late", format!("{cell} {at_ms}"), || {
            format!("{cell}'s durable alarm at {at_ms} is {late} ms late, and {bound} suffice")
        });
    }

    /// **A cell does not come and go for nothing.** Each round costs a claim, a
    /// restore and an upload.
    pub fn wake_loop(&mut self, t: u64, who: &str, cell: &str, rounds: u32) {
        let detail =
            format!("{cell} woke and slept {rounds} times without any work, last on {who}");
        self.violation(t, "wake-loop", detail);
    }

    /// **The idle time counts from the last use**, whether that was a request, an alarm
    /// or work after an answer.
    pub fn slept_early(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        what: &str,
        quiet: u64,
        idle: u64,
    ) {
        let detail =
            || format!("{who} evicted {cell} {quiet} ms after {what}, with an idle time of {idle}");
        let subject = format!("{who} {cell}");
        self.fail_once(t, "slept-early", subject, detail);
    }

    /// **A stop lets the handlers end that ran at the signal**, while there is time.
    pub fn cut_in_window(&mut self, t: u64, who: &str, cell: &str, request: u64, left: u64) {
        let detail = format!(
            "{who} stops, and cut request {request} on {cell} with {left} ms left for the handlers"
        );
        self.violation(t, "cut-in-window", detail);
    }

    /// **A sleeping cell keeps its hibernatable sockets.**
    pub fn socket_forgotten(&mut self, t: u64, who: &str, cell: &str, held: usize, known: usize) {
        let detail =
            format!("{cell} sleeps on {who} with {held} open sockets, and the core knows {known}");
        self.violation(t, "socket-forgotten", detail);
    }

    /// A violation that a judge sees at every look, reported once per `subject`.
    fn fail_once(
        &mut self,
        at_ms: u64,
        kind: &'static str,
        subject: String,
        detail: impl FnOnce() -> String,
    ) {
        if self.watched_keys.insert((kind, subject)) {
            self.violation(at_ms, kind, detail());
        }
    }

    /// **A node does not end over its own record.** `who` took its lease record
    /// for that of another writer, and no one else had written it. The store
    /// applies a write late when it is slow, and that is no reason to lose a
    /// healthy node.
    pub fn fenced_by_itself(&mut self, t: u64, who: &str) {
        let detail = format!("{who} ended over a lease record that it wrote itself");
        self.violation(t, "fenced-by-itself", detail);
    }

    /// **Liveness.** Once faults have healed, the fleet must serve every
    /// cell before the deadline.
    pub fn unserved(&mut self, t: u64, phase: &str, cell: &str) {
        self.violation(
            t,
            "liveness",
            format!("{phase}: {cell} was not served before its deadline"),
        );
    }

    /// **A stuck proof fails.** A write waits for its proof only while its transaction
    /// comes closer to the bucket than it ever was (`celld_logic::durability`).
    pub fn waits_without_progress(&mut self, t: u64, who: &str, cell: &str) {
        let detail = format!("{who} waits on for {cell}, and nothing new reached the bucket");
        self.violation(t, "proof-without-progress", detail);
    }

    /// **A follower drops only what the bucket has.** The leader says how far the bucket covers
    /// its log, and nobody else has the rows below that.
    pub fn follower_dropped(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, to: usize) {
        let held = self.held(cell, epoch).len();
        if held < to {
            let detail = format!(
                "{who} dropped {to} writes of {cell} epoch {epoch}, but the bucket holds {held}"
            );
            self.violation(t, "dropped-before-the-bucket", detail);
        }
    }

    /// **A large write holds back no other cell.** In a fleet without a fault each small
    /// write is proven in time, also while the node packs a large one.
    pub fn refused_beside_a_packing(&mut self, t: u64, who: &str, cell: &str, other: &str) {
        let detail =
            format!("{who} refused a write of {cell} while it packed a large one of {other}");
        self.violation(t, "refused-beside-a-packing", detail);
    }

    /// **The nodes are not the only ones with an older write.** In a fleet without a fault a
    /// bundle brings each small write to the bucket within seconds, also while the node
    /// packs a large one. All nodes that have it can die at once.
    pub fn only_on_the_nodes(&mut self, t: u64, who: &str, cell: &str, ms: u64) {
        self.fail_once(t, "only-on-the-nodes", format!("{who} {cell}"), || {
            format!("{who} has a write of {cell} since {ms} ms that is not in the bucket")
        });
    }

    /// **No local route without a runtime.** When the core tells a request
    /// to run here, a runtime for the cell must be published here.
    pub fn routed_local(&mut self, t: u64, node: &str, cell: &str, published: bool) {
        if !published {
            self.violation(
                t,
                "local-without-runtime",
                format!("{node} routed a request for {cell} locally with no published runtime"),
            );
        }
    }

    /// **Nothing is revealed before it is durable.** A response reveals
    /// everything its handler saw: the cell's database up to `saw` when it
    /// answered, which includes its own write if it made one. When the
    /// response leaves, the bucket must hold all of that for the epoch, and
    /// a write must sit at the position it was committed at.
    ///
    /// `saw` comes from the simulated database, not from what the shell
    /// told the core, so a shell that understates what a handler saw
    /// cannot fool the core and this check together.
    ///
    /// **No stale read.** Whatever a response reveals must include every
    /// write a client had already been told succeeded when this request was
    /// sent. Otherwise two nodes served the cell at once: the one that
    /// acknowledged and the one that answered from older state.
    ///
    /// **No ack without a fresh ownership read.** A write proven through
    /// the bucket is acknowledged only after a read of the owner record,
    /// made once the bucket held the write, named this process's node at
    /// this epoch (`docs/guarantees.md`).
    pub fn response_released(&mut self, t: u64, store: &Store, who: &str, reveal: &Reveal) {
        let Reveal {
            cell,
            epoch,
            committed,
            seen,
            sent_at,
        } = reveal;
        let (cell, epoch, committed, sent_at) = (cell.as_str(), *epoch, *committed, *sent_at);
        let saw = seen.len() as u64;
        // Writes get their ids in the order of their commits, so only a planted bug can
        // leave a database that is not sorted.
        let sorted = seen.is_sorted();
        let saw_write = |write: &WriteId| match sorted {
            true => seen.binary_search(write).is_ok(),
            false => seen.contains(write),
        };
        let missed = self
            .acked_at
            .get(cell)
            .into_iter()
            .flatten()
            .filter(|(at, write)| *at < sent_at && !saw_write(write))
            .copied()
            .collect::<Vec<_>>();
        if let Some((at, write)) = missed.first() {
            let detail = format!(
                "{who} answered a request for {cell} sent at {sent_at} from epoch {epoch} \
                 without write {write}, acknowledged at {at}"
            );
            let missed: Vec<_> = missed.iter().map(|(_, write)| *write).collect();
            let cause = self.why_stale(t, who, cell, epoch, &missed);
            self.explained(t, "stale-read", detail, cause);
        }
        self.superseded_read(t, who, cell, epoch, sent_at);
        if let Some((write, position)) = committed {
            let durable_since = self
                .durable_at
                .get(&(cell.to_string(), epoch))
                .and_then(|times| times.get(position as usize - 1))
                .copied();
            let read = self
                .verified_at
                .get(&(who.to_string(), cell.to_string(), epoch))
                .copied();
            let fresh = matches!((durable_since, read), (Some(d), Some(r)) if r >= d);
            let proved = &seen[..(position as usize).min(seen.len())];
            if !fresh && !self.fleet_holds(who, cell, epoch, proved) {
                self.violation(
                    t,
                    "unverified-ack",
                    format!(
                        "{who} acknowledged write {write} of {cell} epoch {epoch} with no \
                         ownership read since the bucket held it at {durable_since:?} \
                         (last read {read:?})"
                    ),
                );
            }
        }
        // What the bucket held once anything was uploaded for the epoch, or
        // else the chain it was restored from.
        let durable = match self.held(cell, epoch).len() {
            0 => store.base_len(cell, epoch),
            len => len,
        } as u64;
        // Durable in the bucket, or on every follower of the process's log.
        let fleet = self.fleet_holds(who, cell, epoch, seen);
        let Some((write, position)) = committed else {
            if durable < saw && !fleet {
                self.violation(
                    t,
                    "read-before-durable",
                    format!(
                        "a read of {cell} epoch {epoch} saw {saw} writes and was released, \
                         but the bucket holds only {durable}"
                    ),
                );
            }
            return;
        };
        let prefix = self.held(cell, epoch);
        let at = position.checked_sub(1).and_then(|i| prefix.get(i as usize));
        if (at != Some(&write) || durable < saw) && !fleet {
            self.violation(
                t,
                "ack-before-durable",
                format!(
                    "write {write} of {cell} epoch {epoch} at position {position} was \
                     acknowledged after its handler saw {saw} writes, but the bucket holds \
                     {durable} and {at:?} there"
                ),
            );
        }
        // **No ack after a takeover.** A later epoch that already opened
        // without this write has lost it, even though this epoch's prefix
        // holds it: the ack came too late.
        let missing = self
            .opened
            .range((cell.to_string(), epoch + 1)..(cell.to_string(), Epoch::MAX))
            .find(|(_, content)| !content.contains(&write))
            .map(|((_, later), _)| *later);
        if let Some(later) = missing {
            let detail = format!(
                "write {write} of {cell} epoch {epoch} was acknowledged after epoch \
                 {later} had already opened without it"
            );
            let doomed = self.doomed(cell, epoch, write);
            self.explained(t, "late-ack", detail, doomed.then_some(Cause::InPlace));
        }
        self.acked.insert((cell.to_string(), epoch, write));
        if fleet && !self.held(cell, epoch).contains(&write) {
            let key = (who.to_string(), cell.to_string(), epoch, write);
            self.fleet_acked.insert(key);
        }
        self.acked_at
            .entry(cell.to_string())
            .or_default()
            .push((t, write));
    }

    /// **No acknowledged write is lost.** A database opened at `epoch` must
    /// hold every write acknowledged so far at that epoch or an earlier one.
    /// That is what the acknowledgement promised: whoever owns the cell next
    /// sees the write. Reopening the same epoch, after a crash, is held to
    /// the same promise.
    ///
    /// **A restore is a real state.** What it opens with must be a state
    /// some database of an earlier epoch actually held: a prefix of one of
    /// its lineages. A hole, a reordering or a foreign write is not. Only a
    /// clean reload, which `resumed` the predecessor's file, may open with a
    /// state of this same epoch.
    ///
    /// Returns the lineage this database starts, for `committed`.
    pub fn replica_opened(
        &mut self,
        t: u64,
        node: &str,
        cell: &str,
        epoch: Epoch,
        content: &[WriteId],
        resumed: bool,
    ) -> usize {
        let below = epoch + u64::from(resumed);
        let real = content.is_empty()
            || self
                .lineages
                .range((cell.to_string(), 0)..(cell.to_string(), below))
                .flat_map(|(_, lineages)| lineages)
                .any(|lineage| lineage.starts_with(content));
        if !real {
            self.violation(
                t,
                "torn-restore",
                format!(
                    "{node} opened {cell} epoch {epoch} with {} writes that no earlier \
                     database ever held in that order",
                    content.len()
                ),
            );
        }
        let lineages = self.lineages.entry((cell.to_string(), epoch)).or_default();
        lineages.push(content.to_vec());
        let lineage = lineages.len() - 1;
        let content: BTreeSet<WriteId> = content.iter().copied().collect();
        let lost: Vec<(Epoch, WriteId)> = self
            .acked
            .range((cell.to_string(), 0, 0)..=(cell.to_string(), epoch, WriteId::MAX))
            .map(|(_, of, write)| (*of, *write))
            .filter(|(_, write)| !content.contains(write))
            .collect();
        if let Some((_, first)) = lost.first() {
            let detail = format!(
                "{node} opened {cell} epoch {epoch} without {} acknowledged write(s), \
                 first {first}",
                lost.len()
            );
            let doomed = (lost.iter()).all(|(of, write)| self.doomed(cell, *of, *write));
            self.explained(t, "lost-write", detail, doomed.then_some(Cause::InPlace));
        }
        // Watched: **no proven alarm commit is lost** either. Losing one
        // runs the handler again, or brings back an alarm whose wake entry
        // the core already deleted.
        let lost: Vec<WriteId> = self
            .handler_proven
            .range((cell.to_string(), 0, 0)..=(cell.to_string(), epoch, WriteId::MAX))
            .map(|(_, _, write)| *write)
            .filter(|write| !content.contains(write))
            .collect();
        if let Some(first) = lost.first() {
            self.watch(
                t,
                "lost-handler-write",
                format!("{cell} {epoch}"),
                format!(
                    "{node} opened {cell} epoch {epoch} without {} proven alarm handler \
                     write(s), first {first}",
                    lost.len()
                ),
            );
        }
        self.opened.insert((cell.to_string(), epoch), content);
        lineage
    }
}

/// Record `node` as the writer of `cell` epoch `epoch` unless another node
/// already is; return that other node.
fn first_writer(
    writers: &mut BTreeMap<(String, Epoch), String>,
    node: &str,
    cell: &str,
    epoch: Epoch,
) -> Option<String> {
    let first = writers
        .entry((cell.to_string(), epoch))
        .or_insert_with(|| node.to_string());
    (first != node).then(|| first.clone())
}
