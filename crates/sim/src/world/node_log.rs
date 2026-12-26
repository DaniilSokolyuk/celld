//! The fleet log, as `node_log.rs` and `log_tier.rs` run it in the fleet
//! posture (`CELLD_DURABILITY=fleet`).
//!
//! - A process opens a log when it starts: a *session*, named by its lease
//!   generation, with up to two followers on other machines. Its lease
//!   writes carry the log's state (`Open`) in their body, and it proves
//!   nothing through the fleet until one of them has landed.
//! - Each commit ships the cell's database to every follower, which keeps
//!   it on its disk. Once every follower has confirmed a position, the
//!   output gate may release it: `DurableReached { source: Fleet }`, with
//!   no read of the owner record. The bucket gets the same writes only on
//!   the bundle loop's tick, as one bundle of the session
//!   (`log/<session>/bundle/<seq>`) for every open database with writes
//!   past what the bucket covers. A bundle counts as durable for the gate
//!   only if the record is still open at its log epoch once it lands
//!   (`bundle_credit_allowed`), and otherwise degrades its shipper: a
//!   fenced leader's late bundle proves nothing. No restore reads bundles; a stop's final upload, a fold and a
//!   recovery copy their rows into the per-cell prefixes.
//! - The first fleet proof of each log epoch waits for the activation
//!   fence: the shell publishes the record with `may_have_fleet_acks` and
//!   nudges the core into renewing (`NudgeNodeLease`), and credits the
//!   proofs only once an applied lease write carried it. That flag is what
//!   recovery and folds read. Without one within 10 s, the shipper
//!   degrades and the proofs never credit.
//! - When a node takes over a cell from a dead owner whose lease says its
//!   log is not sealed, the core asks for `RecoverNodeLog` first. Recovery
//!   claims the log in the lease body, seals every follower it can reach,
//!   so the dead leader can never again prove a write through them,
//!   uploads what they hold into the bucket, and marks the lease body
//!   `Sealed` (`recovery`). A restart does the same for its own predecessor
//!   before it takes the lease over.
//! - A cell epoch that ends without its final upload keeps what its log
//!   shipped or a bundle covers as a tail (`Process::tails`).
//!   The cell's next restore here first folds in what the followers and
//!   the session's bundles hold of it (`fold_cell`); a recovery drains every
//!   bundle of the session.
//! - A follower is a complete witness when it holds every frame of the
//!   session's current log epoch up to the highest it received. Without
//!   one, a session that may have fleet acks at that epoch fails a fold
//!   while an answer can still change (a member does not answer, or the
//!   leader still ships at that epoch), and otherwise declares the loss of
//!   the cell's tail. Recovery waits for every follower that might still
//!   come back; once all are conclusively gone, it declares a bounded loss,
//!   as production does. Both decide with `log_tier::fold_verdict` (`fold`).
//!   A booting process answers for its disk while it waits for its own
//!   predecessor (`RecoveryListener`).
//! - A member that fails an append degrades the shipper, which reopens the
//!   log at the next log epoch with a new ensemble (`ensemble`). A joiner
//!   holds only the rows from where the old epoch's shipping stopped, and a
//!   follower drops what it held of an earlier epoch when it adopts a new
//!   one. Fold and recovery read the current epoch's members only.
//!
//! - Gray followers (`Faults::gray_followers`) write appends and answer
//!   probes late, in the order their disk took them; an append is on the
//!   disk only once written. The posture watch probes idle members and runs `log_evict`'s
//!   verdicts, its swap rate cap and its correlated-stall test, as
//!   production's `evict_gray_followers` does: a correlated stall suspects
//!   the leader itself, and only a probe's answer or a completed round
//!   lifts that.
//!
//! Not modelled: the incapable-peer quarantine (every simulated peer can follow), hedged
//! retransmission of a slow append (`run_hedged`), recruitment at startup
//! (a process opens its log with the machines it finds, and a process
//! that starts alone never opens one), and the epoch opener's forced
//! compaction (`queue_epoch_opener`).

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::log_evict::{EvictionPolicy, FollowerHealth};
use celld_logic::log_tier::{LogState, ShipLedger};
use celld_logic::{Epoch, Event, OpId};

pub(super) use self::recovery::{Recovery, Step as RecoveryStep, CLAIM_TTL_MS};
use self::recovery::{Runner, Waiter};
use super::bucket::{Fate, StoreReq};
use super::{shutdown, Item, Work, World, OPERATION_DEADLINE_MS};
use crate::store::Row;
use crate::{Mutation, WriteId};

mod activation;
mod asks;
mod bundle_gc;
mod ensemble;
mod evict;
mod fold;
mod last_copy;
mod recovery;

use activation::Activation;
pub(super) use asks::Asks;
use asks::ASK_PAUSE_MS;

/// How long a stop waits for the lease write that seals its log.
const CLOSE_LOG_MS: u64 = 10_000;

/// How often the bundle loop flushes to the bucket (`CELLD_LOG_FLUSH_MS`).
const FLUSH_MS: u64 = 2_000;
/// Followers per session.
const FOLLOWERS: usize = 2;
/// One-way latency between two nodes.
const PEER_MS: (u64, u64) = (1, 5);
/// How long an append may stay unconfirmed before it fails and the
/// shipper degrades ("member append failed"): the lane's deadline,
/// `log_evict`'s backstop plus 100 ms.
fn append_deadline_ms() -> u64 {
    EvictionPolicy::default().backstop_ms + 100
}

/// How far the stop of a process is with its log.
#[derive(Clone, Copy)]
struct Closing {
    /// The process waits no longer than this, for the bucket to hold every
    /// row, and then again for the lease write.
    until: u64,
    /// Its lease writes carry `Sealed`.
    sealing: bool,
}

/// The log a process leads.
pub(super) struct Log {
    session: String,
    /// The log epoch the shipper ships at: the record's, once the leader
    /// heard its reopen applied.
    epoch: u64,
    /// A lease write carrying `Open` landed: fleet proofs may begin.
    open: bool,
    /// The process stops.
    closing: Option<Closing>,
    /// A lease write carrying `Sealed` landed.
    closed: bool,
    /// The node leaves, so no epoch opens (`needs_no_follower`).
    left: bool,
    posture: Posture,
    /// The longest database of each cell epoch each follower confirmed.
    confirmed: BTreeMap<(usize, String, Epoch), usize>,
    /// The longest database of each cell epoch shipped so far.
    shipped: BTreeMap<(String, Epoch), usize>,
    /// Where this log epoch's fragment of each cell epoch starts: what
    /// was shipped when it reopened, which its barrier put in the bucket.
    /// A joiner holds only the rows from there on.
    floor: BTreeMap<(String, Epoch), usize>,
    /// The frames that the bucket may not cover yet, and what it covers: the followers
    /// drop that (`covered_seq` in the ship loop).
    ledger: ShipLedger<((String, Epoch), usize)>,
    covered: BTreeMap<(String, Epoch), usize>,
    /// What the bundle in flight carries. Only a planted bug looks at it.
    flying: BTreeMap<(String, Epoch), usize>,
    /// A bundle flush is in flight: the loop awaits it before its next.
    bundling: bool,
    /// Whether this log epoch's record says it may have fleet acks.
    activation: Activation,
    /// The members' append latencies and outstanding appends, as the lanes
    /// record them, and the eviction watch judges them (`log_evict`).
    health: FollowerHealth,
    /// When each member's append of each frame of this log epoch went out,
    /// on this process's monotonic clock, until it answers or its lane
    /// deadline passes; frame 0 is an idle probe. A frame with a lane here
    /// is an outstanding round (`outstanding`).
    sent: BTreeMap<(u64, usize), u64>,
    /// Every member stalled at once: the fault is likely ours, so
    /// recruitment parks until a member answers a probe.
    suspect_self: bool,
    /// The followers whose last probe failed.
    silent: BTreeSet<usize>,
    /// The followers that leave, and when each of them said so last (`Leaving`).
    leaving: BTreeMap<usize, super::Time>,
    /// When a fold may give up on a follower without a lease record, by log
    /// epoch and follower, on the monotonic clock (`absent_followers`).
    absent: BTreeMap<(u64, usize), u64>,
    /// A maintain pass is in flight, begun at this log epoch, and whether
    /// the posture watch began it (the watch awaits its passes).
    pass: Option<(u64, bool)>,
    /// When the posture watch last tried a repair, and how long it waits
    /// before the next.
    repair_tried: super::Time,
    repair_ms: u64,
}

/// Whether a log ships to its ensemble.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Posture {
    Shipping,
    /// A member failed an append: nothing ships until a reopen installs
    /// a new ensemble, and the gate rides the bundle loop.
    Degraded,
}

/// What a machine's disk holds as a follower. A wipe loses all of it.
#[derive(Default)]
pub(super) struct FollowerDisk {
    /// Sessions this disk joined, and how many of their frames it holds
    /// and the highest it received. Holding every frame up to the highest
    /// makes it a complete witness, as a ranged tail that covers its range
    /// does (`range.complete`). A frame a partition dropped leaves a gap
    /// for good; a wipe forgets the session, so the frames after it do too.
    joined: BTreeMap<String, Frames>,
    /// Sessions recovery sealed here: it refuses their appends forever.
    sealed: BTreeSet<String>,
    /// What it holds of each cell epoch of each session.
    copies: BTreeMap<(String, String, Epoch), Copy>,
}

/// A follower's copy of a cell epoch's database.
#[derive(Default)]
struct Copy {
    /// Where its fragment starts: the rows below are the bucket's to
    /// supply.
    from: usize,
    rows: Vec<WriteId>,
}

/// The frames of one log epoch of a session a follower holds.
#[derive(Clone, Copy, Default)]
struct Frames {
    epoch: u64,
    held: u64,
    highest: u64,
}

/// One session as its log record names it: its leader, its log epoch and
/// that epoch's followers, how many frames it has shipped at it, and
/// whether the fleet may have proved a write at it (`may_have_fleet_acks`,
/// set by a lease write that carries it, cleared by a reopen, or once no
/// follower is left and the bucket has every row).
pub(super) struct Session {
    node: usize,
    inc: u64,
    epoch: u64,
    ensemble: Vec<usize>,
    frames: u64,
    proved: bool,
    /// The oracle's side of `proved`: a fleet proof did credit the gate at
    /// this log epoch, whatever the record says.
    credited: bool,
}

/// When the replicator uploads a cell epoch to the bucket.
pub(super) enum Upload {
    /// A handler committed a write.
    Commit,
    /// A proof waits on the bucket: an output gate's, or an eviction's.
    Wait { evict: bool },
    /// An upload landed, and the epoch may still have more to send; its
    /// stop may be waiting for the last of it.
    Landed { stopping: bool },
}

/// How a bundle flush ended.
pub(super) enum Flushed {
    /// The PUT failed, or nobody knows whether it applied.
    Failed,
    /// It landed with the record still open at its log epoch: the rows,
    /// each a cell epoch and its length, count for the gate.
    Credited(Vec<(String, Epoch, usize)>),
    /// It landed after the record moved under it: the shipper of
    /// `log_epoch` degrades.
    Refused { log_epoch: u64 },
}

pub(super) enum LogWork {
    /// A leader asks this follower to join its session.
    Join {
        session: String,
    },
    /// A leader ships a cell epoch's database to this follower.
    Append {
        session: String,
        leader: (usize, u64),
        log_epoch: u64,
        /// The frame's place in the log epoch, from 1.
        frame: u64,
        cell: String,
        epoch: Epoch,
        /// Where the fragment starts (`Log::floor`).
        from: usize,
        /// What the bucket covers of each cell epoch in this log epoch (`truncate_to`).
        covered: BTreeMap<(String, Epoch), usize>,
        content: Vec<WriteId>,
        /// The follower's disk has written it: it waited its turn there.
        written: bool,
    },
    /// A follower confirmed holding `len` writes of a cell epoch.
    Confirmed {
        follower: usize,
        log_epoch: u64,
        frame: u64,
        cell: String,
        epoch: Epoch,
        len: usize,
    },
    /// A lease write carrying `Open` applied: the log is open, and the core
    /// hears of the write. With `acks`, the body also carried that log
    /// epoch's record with `may_have_fleet_acks` set.
    LeaseApplied {
        event: Event,
        acks: Option<u64>,
    },
    /// An idle probe of a follower (an empty append), and its answer.
    Probe {
        leader: (usize, u64),
        started: u64,
    },
    ProbeAnswered {
        follower: usize,
        started: u64,
    },
    /// A probe's lane deadline: unanswered, it failed.
    ProbeDeadline {
        follower: usize,
        started: u64,
    },
    /// The process of the follower is not there: its machine refuses the probe.
    ProbeRefused {
        follower: usize,
        started: u64,
    },
    /// A follower says that it leaves.
    Leaves {
        follower: usize,
    },
    /// An activation at `log_epoch` ran out of time.
    ActivationTimeout {
        log_epoch: u64,
    },
    /// The bundle loop's tick.
    Flush,
    /// A bundle flush ended.
    Bundled(Flushed),
    /// A frame's backstop ran out: every member must have confirmed it.
    Backstop {
        log_epoch: u64,
        frame: u64,
    },
    /// The posture watch's poll.
    Watch,
    /// The maintenance loop's tick.
    Tick,
    /// A maintain pass's read of the peers' leases answered: each lease's
    /// machine and expiry, or nothing if the read failed.
    PeersRead(Option<Vec<(usize, u64)>>),
    /// A reopen's lease write answered: the record's epoch and ensemble
    /// if it moved past the shipper's, or nothing.
    Reopened(Option<(u64, Vec<usize>)>),
    /// The lease write that takes the mark of an epoch back answered.
    Unmarked,
    /// Ask the silent followers of the dead session of `owner` again.
    AskAgain {
        owner: String,
        session: String,
    },
    /// `RecoverNodeLog` for the cells of `owner`, answered `answer_ms`
    /// later unless the answer is lost.
    Recover {
        op: OpId,
        owner: String,
        answer_ms: Option<u64>,
    },
}

impl World {
    pub(super) fn log_work(&mut self, node: usize, work: LogWork) {
        match work {
            LogWork::Join { session } => self.join(node, session),
            LogWork::Append {
                session,
                leader,
                log_epoch,
                frame,
                cell,
                epoch,
                from,
                covered,
                content,
                written,
            } => {
                // The disk writes it in its turn, and a slow one later: a
                // crash before then loses it.
                let wait = if written { 0 } else { self.gray_delay(node) };
                if wait > 0 {
                    let work = Work::Log(LogWork::Append {
                        session,
                        leader,
                        log_epoch,
                        frame,
                        cell,
                        epoch,
                        from,
                        covered,
                        content,
                        written: true,
                    });
                    self.work(node, wait, work);
                    return;
                }
                let at = (log_epoch, frame);
                self.append(
                    node, session, leader, at, cell, epoch, from, covered, content,
                )
            }
            LogWork::Confirmed {
                follower,
                log_epoch,
                frame,
                cell,
                epoch,
                len,
            } => self.confirmed(node, follower, (log_epoch, frame), cell, epoch, len),
            LogWork::Backstop { log_epoch, frame } => self.backstop(node, log_epoch, frame),
            LogWork::Watch => self.watch(node),
            LogWork::Probe { leader, started } => self.answer_probe(node, leader, started),
            LogWork::ProbeAnswered { follower, started } => self.probed(node, follower, started),
            LogWork::ProbeDeadline { follower, started }
            | LogWork::ProbeRefused { follower, started } => {
                self.probe_failed(node, follower, started);
            }
            LogWork::Leaves { follower } => self.hear_leaving(node, follower),
            LogWork::Tick => self.tick(node),
            LogWork::PeersRead(peers) => self.peers_read(node, peers),
            LogWork::Reopened(record) => self.reopened(node, record),
            LogWork::Unmarked => self.pass_ended(node),
            LogWork::LeaseApplied { event, acks } => self.lease_applied(node, event, acks),
            LogWork::ActivationTimeout { log_epoch } => self.activation_timeout(node, log_epoch),
            LogWork::Flush => self.flush(node),
            LogWork::Bundled(flushed) => self.flush_ended(node, flushed),
            LogWork::AskAgain { owner, session } => self.ask_again(node, owner, session),
            LogWork::Recover {
                op,
                owner,
                answer_ms,
            } => self.recover_op(node, op, &owner, answer_ms),
        }
    }

    /// A leader asks this machine's disk to follow its session.
    fn join(&mut self, node: usize, session: String) {
        let joined = &mut self.machines[node].disk.log.joined;
        joined.entry(session).or_default();
    }

    /// A lease write carrying the log applied: the log is open or closed, an
    /// activation it carried applies, and the core hears of the write.
    fn lease_applied(&mut self, node: usize, event: Event, acks: Option<u64>) {
        let sealed = matches!(
            event,
            Event::NodeLeaseCasCompleted {
                stamped_log_state: Some(LogState::Sealed),
                ..
            }
        );
        if sealed {
            if let Some(log) = self.machines[node].proc_mut().log.as_mut() {
                log.closed = true;
            }
        } else {
            self.log_opened(node);
        }
        if let Some(log_epoch) = acks {
            self.activated(node, log_epoch);
        }
        self.drive(node, event);
    }

    /// The bundle loop's tick: flush every open database with writes past
    /// what the bucket covers, unless the last flush is still in flight.
    fn flush(&mut self, node: usize) {
        self.work(node, FLUSH_MS, Work::Log(LogWork::Flush));
        // A log that closes begins no flush (`begin_flush`).
        let flushes_on = self.config.mutation == Some(Mutation::FlushWhileClosing);
        if self.closing(node) && !flushes_on {
            return;
        }
        self.judge_brought(node);
        let rows = self.flush_rows(node);
        let log = self.machines[node].proc().log.as_ref();
        if rows.is_empty() || log.is_none_or(|log| log.bundling) {
            return;
        }
        // The planted bugs are what celld did up to ds.6: a bundle took one cell after the
        // other, and waited for the one that was packed.
        let waits = matches!(
            self.config.mutation,
            Some(Mutation::RoundWaitsForTheLargest | Mutation::BundleWaitsForThePacking)
        );
        if waits && self.is_packed_now(node, None) {
            return;
        }
        if self.keeps_a_slow_cell(node) {
            return;
        }
        // A packing has the database of its cell, and the others do not wait for it.
        let rows = self.pass_over_packed(node, rows);
        let log = self.machines[node].proc_mut().log.as_mut();
        let log = log.expect("checked");
        if rows.is_empty() {
            return;
        }
        log.bundling = true;
        let lens = rows
            .iter()
            .map(|(cell, epoch, rows)| ((cell.clone(), *epoch), rows.len()));
        log.flying = lens.collect();
        let req = StoreReq::Bundle {
            session: log.session.clone(),
            log_epoch: log.epoch,
            rows,
        };
        self.store_call(node, req);
    }

    /// A bundle flush ended.
    fn flush_ended(&mut self, node: usize, flushed: Flushed) {
        let Some(log) = self.machines[node].proc_mut().log.as_mut() else {
            return;
        };
        log.bundling = false;
        log.flying.clear();
        match flushed {
            Flushed::Failed => {}
            Flushed::Credited(mut rows) => {
                rows.extend(self.passed_over(node));
                self.bundled(node, rows)
            }
            // Only the shipper that owned the flush's epoch.
            Flushed::Refused { log_epoch } if log_epoch == log.epoch => {
                self.degrade(node, "the record moved under a bundle flush");
            }
            Flushed::Refused { .. } => {}
        }
    }

    /// `RecoverNodeLog` for the cells of `owner`.
    fn recover_op(&mut self, node: usize, op: OpId, owner: &str, answer_ms: Option<u64>) {
        let runner = Runner::Process(self.machines[node].inc);
        let op = Some(op);
        self.recover(node, runner, owner, Waiter { op, answer_ms });
    }

    /// The process on `node` starts: in the fleet posture, open its log
    /// with up to two followers among the other machines. A machine alone
    /// opens none (`create_record` refuses an empty ensemble).
    pub(super) fn open_log(&mut self, node: usize) {
        if !self.config.fleet {
            return;
        }
        let mut peers: Vec<usize> = (0..self.machines.len())
            .filter(|&m| m != node && !self.machines[m].retired)
            .collect();
        let mut ensemble = Vec::new();
        while ensemble.len() < FOLLOWERS && !peers.is_empty() {
            let i = self.net_rng.below(peers.len() as u64) as usize;
            ensemble.push(peers.remove(i));
        }
        if ensemble.is_empty() {
            return;
        }
        let inc = self.machines[node].inc;
        let session = shutdown::generation(node, inc);
        for &follower in &ensemble {
            let work = Work::Log(LogWork::Join {
                session: session.clone(),
            });
            self.peer_send(node, follower, None, work);
        }
        let entry = Session {
            node,
            inc,
            epoch: 1,
            ensemble: ensemble.clone(),
            frames: 0,
            proved: false,
            credited: false,
        };
        self.sessions.insert(session.clone(), entry);
        let who = self.who(node);
        self.checker.log_opened(&who, &ensemble);
        self.machines[node].proc_mut().log = Some(Log {
            session,
            epoch: 1,
            open: false,
            posture: Posture::Shipping,
            confirmed: BTreeMap::new(),
            shipped: BTreeMap::new(),
            floor: BTreeMap::new(),
            ledger: ShipLedger::default(),
            covered: BTreeMap::new(),
            flying: BTreeMap::new(),
            bundling: false,
            activation: Activation::Idle,
            closing: None,
            closed: false,
            left: false,
            health: FollowerHealth::default(),
            sent: BTreeMap::new(),
            suspect_self: false,
            silent: BTreeSet::new(),
            leaving: BTreeMap::new(),
            absent: BTreeMap::new(),
            pass: None,
            repair_tried: 0,
            repair_ms: ensemble::REPAIR_MS,
        });
        self.work(node, FLUSH_MS, Work::Log(LogWork::Flush));
        self.work(node, ensemble::WATCH_MS, Work::Log(LogWork::Watch));
        self.work(node, ensemble::TICK_MS, Work::Log(LogWork::Tick));
    }

    /// Whether the replicator uploads now. In the bucket posture every
    /// write goes up at once. A process that leads a log flushes on the
    /// bundle loop's tick instead; only an eviction's proof kicks the
    /// flush (`handoff_wait`), and a stop's final upload runs to the end. Once
    /// the log closes, there are no bundles, and every write goes up at once.
    pub(super) fn upload_due(&self, node: usize, why: Upload) -> bool {
        self.machines[node].proc().log.is_none()
            || (self.closing(node) && self.config.mutation != Some(Mutation::FlushWhileClosing))
            || self.uploads_alone(node)
            || match why {
                Upload::Commit => false,
                Upload::Wait { evict } => evict,
                Upload::Landed { stopping } => stopping,
            }
    }

    /// The log has no follower that takes what is written, so each cell goes to the bucket by
    /// itself and at once, beside the bundles (`sync_loop` when it is not `paced`).
    pub(super) fn uploads_alone(&self, node: usize) -> bool {
        !self.closing(node) && !self.log_ships(node)
    }

    /// The process stops and closes its log.
    pub(super) fn closes_log(&self, node: usize) -> bool {
        self.closing(node)
    }

    fn closing(&self, node: usize) -> bool {
        (self.machines[node].proc().log.as_ref()).is_some_and(|log| log.closing.is_some())
    }

    /// The process on `node` sealed its own log with a lease write.
    pub(super) fn judge_sealed(&mut self, node: usize, session: &str) {
        let who = self.who(node);
        for ((cell, epoch), rows) in self.store.bundle_rows(session, None) {
            if self.store.percell_len(&cell, epoch) < rows.len() {
                self.checker.sealed_over_bundle(self.t, &who, &cell, epoch);
            }
        }
    }

    /// The session of the log this process leads, if it leads one.
    pub(super) fn log_session(&self, node: usize) -> Option<String> {
        (self.machines[node].proc().log.as_ref()).map(|log| log.session.clone())
    }

    /// The longest database of the cell epoch the process's log shipped.
    pub(super) fn shipped_len(&self, node: usize, cell: &str, epoch: Epoch) -> usize {
        let log = self.machines[node].proc().log.as_ref();
        log.and_then(|log| log.shipped.get(&(cell.to_string(), epoch)))
            .copied()
            .unwrap_or(0)
    }

    fn session(&self, session: &str) -> &Session {
        self.sessions
            .get(session)
            .expect("an open log names a session that opened")
    }

    fn session_mut(&mut self, session: &str) -> &mut Session {
        self.sessions
            .get_mut(session)
            .expect("an open log names a session that opened")
    }

    /// The lease now says the log is open: ship everything open.
    fn log_opened(&mut self, node: usize) {
        let Some(log) = self.machines[node].proc_mut().log.as_mut() else {
            return;
        };
        if log.open || log.closing.is_some() {
            return;
        }
        log.open = true;
        let open: Vec<_> = self.open_epochs(node);
        for (cell, epoch) in open {
            self.pack_and_ship(node, &cell, epoch, false);
        }
    }

    /// Send work to a process on another machine: the one at `inc`, or by
    /// default whichever runs there now. A partition on either side loses
    /// it: the sender's when it sends, the receiver's when it arrives.
    fn peer_send(&mut self, from: usize, to: usize, inc: Option<u64>, work: Work) {
        self.peer_send_after(from, to, inc, work, 0);
    }

    /// `peer_send`, after `extra` ms the sender spends first.
    fn peer_send_after(
        &mut self,
        from: usize,
        to: usize,
        inc: Option<u64>,
        work: Work,
        extra: u64,
    ) {
        if self.machines[from].partition.is_some() {
            return;
        }
        let delay = extra + self.net_rng.range(PEER_MS.0, PEER_MS.1);
        let inc = inc.unwrap_or(self.machines[to].inc);
        self.after(
            delay,
            Item::Peer {
                node: to,
                inc,
                work,
            },
        );
    }

    /// Whether what a cell writes goes to the followers.
    pub(super) fn log_ships(&self, node: usize) -> bool {
        let log = self.machines[node].proc().log.as_ref();
        log.is_some_and(|log| log.open && log.posture == Posture::Shipping)
    }

    /// A cell wrote (`written`), or the log has new followers: the next round takes it, or
    /// it is packed at once in a run without rounds.
    pub(super) fn pack_and_ship(&mut self, node: usize, cell: &str, epoch: Epoch, written: bool) {
        match self.packs_in_rounds() {
            true => self.ask_to_pack(node, cell, epoch, written),
            false => self.ship(node, cell, epoch, usize::MAX),
        }
    }

    /// Ship a cell epoch's database to every follower.
    /// The first `writes` of them are packed.
    pub(super) fn ship(&mut self, node: usize, cell: &str, epoch: Epoch, writes: usize) {
        let Some(content) = self.seen(node, cell, epoch) else {
            return;
        };
        let content = content[..writes.min(content.len())].to_vec();
        let leader = (node, self.machines[node].inc);
        if !self.log_ships(node) {
            return;
        }
        let log = self.machines[node].proc_mut().log.as_mut();
        let log = log.expect("a log that ships");
        let len = log.shipped.entry((cell.to_string(), epoch)).or_default();
        *len = (*len).max(content.len());
        let (session, log_epoch) = (log.session.clone(), log.epoch);
        let covered = self.frames_covered(node);
        let log = self.machines[node].proc_mut().log.as_mut();
        let log = log.expect("a log that ships");
        let from = log.floor.get(&(cell.to_string(), epoch)).copied();
        let from = from.unwrap_or(0);
        let entry = self.session_mut(&session);
        entry.frames += 1;
        let key = (cell.to_string(), epoch);
        let (frame, ensemble) = (entry.frames, entry.ensemble.clone());
        let backstop = Work::Log(LogWork::Backstop { log_epoch, frame });
        self.work(node, append_deadline_ms(), backstop);
        // A frame without a new write says nothing about this epoch in the bucket.
        if self.wrote(node, &key, content.len()) {
            let log = self.machines[node].proc_mut().log.as_mut();
            let log = log.expect("a log that ships");
            log.ledger.shipped(frame, (key, content.len()));
        }
        let mono = self.mono(node);
        let names: Vec<String> = (ensemble.iter())
            .map(|&f| self.machines[f].name.clone())
            .collect();
        let log = self.machines[node]
            .proc_mut()
            .log
            .as_mut()
            .expect("checked");
        for (&follower, name) in ensemble.iter().zip(&names) {
            log.health.append_started(name, mono);
            log.sent.insert((frame, follower), mono);
        }
        for follower in ensemble {
            let work = Work::Log(LogWork::Append {
                session: session.clone(),
                leader,
                log_epoch,
                frame,
                cell: cell.to_string(),
                epoch,
                from,
                covered: covered.clone(),
                content: content.clone(),
                written: false,
            });
            self.peer_send(node, follower, None, work);
        }
    }

    /// How much of each cell epoch the bucket covers, by the frames up to the first one that
    /// it does not cover.
    fn frames_covered(&mut self, node: usize) -> BTreeMap<(String, Epoch), usize> {
        let mutation = self.config.mutation;
        let log = self.machines[node].proc_mut().log.as_mut();
        let log = log.expect("a log that ships");
        let (epoch, flying) = (log.epoch, log.flying.clone());
        let mut ledger = std::mem::take(&mut log.ledger);
        ledger.observe_epoch(epoch);
        let mut done = Vec::new();
        ledger.advance(|(key, len)| {
            let covers = match mutation {
                Some(Mutation::CoveredBeforeTheBundle) => {
                    flying.get(key).is_some_and(|flying| flying >= len)
                }
                Some(Mutation::CoveredWithPassedOver) => self.is_passed_over(node, key),
                _ => false,
            };
            let covers = covers || self.durable_len(node, key) >= *len;
            if covers {
                done.push((key.clone(), *len));
            }
            covers
        });
        let log = self.machines[node].proc_mut().log.as_mut();
        let log = log.expect("a log that ships");
        log.ledger = ledger;
        for (key, len) in done {
            let covered = log.covered.entry(key).or_default();
            *covered = (*covered).max(len);
        }
        log.covered.clone()
    }

    /// A follower receives a cell epoch's database. It keeps it on its disk
    /// and confirms, unless recovery sealed the session here or it already
    /// follows a later log epoch of it. A follower that does not know the
    /// session joins it now; one that knows an earlier epoch adopts this
    /// one and drops what it held of the earlier (`adopt`).
    #[allow(clippy::too_many_arguments)]
    fn append(
        &mut self,
        node: usize,
        session: String,
        leader: (usize, u64),
        (log_epoch, frame): (u64, u64),
        cell: String,
        epoch: Epoch,
        from: usize,
        covered: BTreeMap<(String, Epoch), usize>,
        content: Vec<WriteId>,
    ) {
        if self.has_left(node) {
            return;
        }
        let ignore_seal = self.config.mutation == Some(Mutation::FollowerIgnoresSeal);
        let disk = &mut self.machines[node].disk.log;
        if disk.sealed.contains(&session) && !ignore_seal {
            return;
        }
        let frames = disk.joined.entry(session.clone()).or_default();
        if log_epoch < frames.epoch {
            return;
        }
        if log_epoch > frames.epoch {
            *frames = Frames {
                epoch: log_epoch,
                ..Frames::default()
            };
            disk.copies.retain(|(s, _, _), _| *s != session);
        }
        let mut dropped = Vec::new();
        for ((of, cell, epoch), copy) in &mut disk.copies {
            let covered = covered.get(&(cell.clone(), *epoch));
            if let Some(covered) = covered.filter(|to| *of == session && copy.from < **to) {
                copy.from = *covered;
                dropped.push((cell.clone(), *epoch, *covered));
            }
        }
        let frames = disk.joined.get_mut(&session).expect("joined");
        frames.held += 1;
        frames.highest = frames.highest.max(frame);
        let key = (session.clone(), cell.clone(), epoch);
        let copy = disk.copies.entry(key).or_insert_with(|| Copy {
            from,
            rows: Vec::new(),
        });
        if content.len() > copy.rows.len() {
            copy.rows = content;
            if self.config.mutation == Some(Mutation::FollowerCorrupts) {
                *copy.rows.last_mut().expect("longer than empty") += 1_000_000;
            }
        }
        let held = copy.rows.clone();
        let len = held.len();
        let who = self.who(node);
        self.stats.dropped_rows += dropped.len() as u64;
        for (cell, epoch, to) in dropped {
            (self.checker).follower_dropped(self.t, &who, &cell, epoch, to);
        }
        let leader_who = self.who_at(leader.0, leader.1);
        // The oracle counts a copy of the record's epoch only: what a
        // member holds of an earlier one, the reopen's barrier tiered.
        if self.session(&session).epoch == log_epoch {
            self.checker
                .follower_fsynced(&leader_who, node, &cell, epoch, &held);
        }
        let work = Work::Log(LogWork::Confirmed {
            follower: node,
            log_epoch,
            frame,
            cell,
            epoch,
            len,
        });
        self.peer_send(node, leader.0, Some(leader.1), work);
    }

    /// A follower's confirmation reaches its leader. Once every follower
    /// holds a position, the fleet has proved it. A confirmation of an
    /// earlier log epoch, or of a frame whose backstop already failed it,
    /// proves nothing: production decides each batch once
    /// (`ack_fleet_allowed`).
    fn confirmed(
        &mut self,
        node: usize,
        follower: usize,
        (log_epoch, frame): (u64, u64),
        cell: String,
        epoch: Epoch,
        len: usize,
    ) {
        let mono = self.mono(node);
        let name = self.machines[follower].name.clone();
        let Some(log) = self.machines[node].proc_mut().log.as_mut() else {
            return;
        };
        if log.epoch != log_epoch {
            return;
        }
        // An answer after the lane's deadline failed it already.
        let Some(started) = log.sent.remove(&(frame, follower)) else {
            return;
        };
        log.health.append_completed(&name, mono, mono - started);
        let held = log
            .confirmed
            .entry((follower, cell.clone(), epoch))
            .or_default();
        *held = (*held).max(len);
        let log = self.machines[node].proc().log.as_ref().expect("checked");
        let fleet = (self.session(&log.session).ensemble.iter())
            .map(|f| {
                let key = (*f, cell.clone(), epoch);
                log.confirmed.get(&key).copied().unwrap_or(0)
            })
            .min()
            .unwrap_or(0);
        if fleet == 0 {
            return;
        }
        self.fleet_proof(node, &cell, epoch, fleet);
    }

    /// A bundle's PUT applies, and its rows are in the bucket whatever
    /// follows. They count for the gate only if the record is still open
    /// at the flush's log epoch (`bundle_credit_allowed`), and as held only
    /// while a recovery can still drain them: once one has sealed the
    /// session, no one lists its bundles again.
    pub(super) fn apply_bundle(
        &mut self,
        name: &str,
        session: &str,
        log_epoch: u64,
        rows: Vec<Row>,
    ) -> Flushed {
        let lens: Vec<_> = (rows.iter())
            .map(|(cell, epoch, content)| (cell.clone(), *epoch, content.len()))
            .collect();
        let lease = self.store.read_lease(name);
        let state = lease.filter(|lease| lease.generation == session);
        let state = state.map(|lease| lease.log_state);
        let drainable = state.is_some_and(|state| state != Some(LogState::Sealed));
        for (cell, epoch, content) in rows.iter().filter(|_| drainable) {
            self.checker.bucket_holds(self.t, cell, *epoch, content);
        }
        self.store.put_bundle(session, rows);
        for (cell, _, _) in &lens {
            self.judge_discoverable(cell);
        }
        let open = state == Some(Some(LogState::Open)) && self.session(session).epoch == log_epoch;
        if open || self.config.mutation == Some(Mutation::CreditAfterSeal) {
            Flushed::Credited(lens)
        } else {
            Flushed::Refused { log_epoch }
        }
    }

    /// Before a restart takes the lease over, it recovers the session its
    /// predecessor left open (`ensure_predecessors_recovered`): a call like
    /// any other, which can fail, apply late or never be answered. Until it
    /// succeeds the boot retries, serving its follower disk.
    pub(super) fn boot(&mut self, node: usize) {
        let m = &mut self.machines[node];
        m.booting = true;
        m.boot += 1;
        let boot = m.boot;
        let (apply, answer, failed_at) = match self.fate(node, OPERATION_DEADLINE_MS) {
            Fate::Answered {
                request_ms,
                response_ms,
            } => (Some(request_ms), Some(response_ms), None),
            Fate::Failed {
                at, applies_after, ..
            } => (applies_after, None, Some(at)),
        };
        if let Some(apply_ms) = apply {
            let item = Item::BootRecover {
                node,
                boot,
                answer_ms: answer,
            };
            self.after(apply_ms, item);
        }
        if let Some(at) = failed_at {
            let item = Item::Booted {
                node,
                boot,
                recovered: false,
            };
            self.after(at, item);
        }
    }

    pub(super) fn boot_recover(&mut self, node: usize, boot: u64, answer_ms: Option<u64>) {
        let name = self.machines[node].name.clone();
        let waiter = Waiter {
            op: None,
            answer_ms,
        };
        self.recover(node, Runner::Boot(boot), &name, waiter);
    }

    pub(super) fn booted(&mut self, node: usize, boot: u64, recovered: bool) {
        let m = &self.machines[node];
        if m.boot != boot || !m.booting || m.retired {
            return;
        }
        if recovered {
            self.gc_stale_generations(node);
            self.start(node);
        } else {
            self.note(|| format!("boot n{node} waits for its predecessor's log"));
            self.after(ASK_PAUSE_MS, Item::Restart { node });
        }
    }

    /// A crash kills a process still booting. It had not started, so it
    /// held nothing but its disk; the supervisor boots another.
    pub(super) fn kill_boot(&mut self, node: usize, wipe: bool) {
        let m = &mut self.machines[node];
        m.booting = false;
        m.boot += 1;
        if wipe {
            m.disk = Default::default();
        }
        self.forget_asks(node, wipe);
        self.note(|| {
            format!(
                "crash booting n{node}{}",
                if wipe { " (disk wiped)" } else { "" }
            )
        });
        if self.machines[node].leaving && !self.machines[node].retired {
            self.pod_gone(node);
        } else if !self.machines[node].retired {
            self.schedule_restart(node, false);
        }
    }

    /// A process exits gracefully (`close_gracefully`). No follower
    /// acknowledges a write for it from here on. Once the per-cell layout
    /// holds everything its log shipped and its bundles carried, and no tail
    /// waits for a fold, it seals its own log, and its successor has nothing
    /// to recover. A bundle does not count (`graceful_seal_allowed`). The seal
    /// is in the next lease write that applies (`OwnLog::write`).
    ///
    /// Returns whether the process can exit: the log is sealed, or the time
    /// for that is over.
    pub(super) fn close_log(&mut self, node: usize) -> bool {
        self.degrade(node, "graceful shutdown");
        let (now, until) = (self.t, self.t + CLOSE_LOG_MS);
        let Some(log) = self.machines[node].proc_mut().log.as_mut() else {
            return true;
        };
        log.open = false;
        let begins = log.closing.is_none();
        let closing = *log.closing.get_or_insert(Closing {
            until,
            sealing: false,
        });
        let bundling = log.bundling;
        if log.closed || now >= closing.until {
            return true;
        }
        if begins && self.upload_due(node, Upload::Commit) {
            for (cell, epoch) in self.open_epochs(node) {
                self.upload(node, &cell, epoch);
            }
        }
        // A bundle that is still out can land under the seal.
        if closing.sealing || bundling {
            return false;
        }
        let p = self.machines[node].proc();
        let log = p.log.as_ref().expect("checked");
        let covered = |(cell, epoch): &(String, Epoch), len: usize| {
            self.store.percell_len(cell, *epoch) >= len
        };
        let bundles = self.store.bundle_rows(&log.session, None);
        let flushed = p.tails.is_empty()
            && log.shipped.iter().all(|(key, len)| covered(key, *len))
            && bundles.iter().all(|(key, rows)| covered(key, rows.len()));
        if flushed {
            let log = self.machines[node].proc_mut().log.as_mut();
            log.expect("checked").closing = Some(Closing {
                until,
                sealing: true,
            });
            let nudge = Event::NudgeNodeLease {
                now_ms: 0,
                now_mono_ms: 0,
            };
            self.deliver(node, 1, nudge);
        }
        false
    }

    /// The log state that a lease write of this process carries now.
    pub(super) fn log_stamp(&self, node: usize) -> Option<LogState> {
        let log = self.machines[node].proc().log.as_ref()?;
        Some(match log.closing {
            Some(Closing { sealing: true, .. }) => LogState::Sealed,
            _ => LogState::Open,
        })
    }
}
