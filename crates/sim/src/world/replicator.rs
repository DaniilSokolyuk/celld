//! The replicator: each node's open databases, their uploads to the bucket,
//! and the durability proofs the output gate waits on. It follows
//! `crates/celld/ltx_repl.rs`.
//!
//! A cell's database is a list of write ids. An upload carries the whole
//! list into the epoch's prefix, and one upload runs at a time per epoch.
//!
//! An open database lives in its process; the files under it live on the
//! node's disk. A process that dies leaves its databases on the disk just
//! as they were, with whatever it committed and never uploaded.

use std::collections::BTreeMap;

use celld_logic::durability::{Furthest, ProofProgress, ProofWait};
use celld_logic::restore::previous_epoch_reusable;
use celld_logic::{
    Epoch, Event, Failure, LocalCell, OpId, ProofSource, RestoreOutcome, RestoreSpec,
    RestoredAlarm, StopCause,
};

use super::bucket::StoreReq;
use super::node_log::{FollowerDisk, Upload};
use super::stop::Stop;
use super::{AgendaKey, Work, World, OPERATION_DEADLINE_MS};
use crate::store::{Chain, End, Row};
use crate::{Mutation, WriteId};

/// The budget for one durability proof (`DEFAULT_DURABILITY_TIMEOUT_SECS`
/// in `ltx_repl.rs`). The gate's proof spends it as
/// `celld_logic::durability` says; an eviction's waits it out once.
const PROOF_BUDGET_MS: u64 = 10_000;
/// A large upload has at most this many parts.
const MOST_PARTS: u64 = 8;
/// And each takes at most this long, so that one is longer than a budget, and shorter
/// than the time in which the fleet has to serve a cell again.
pub(super) const PART_MS: u64 = 2_500;
/// How long a write that nobody waits for stays on the disk of its node alone
/// (`CELLD_LTX_BACKGROUND_SYNC_MS`).
const BACKGROUND_SYNC_MS: u64 = 1_000;
/// How long an upload waits before it looks again whether its cell is still packed.
const PACKED_NOW_MS: u64 = 200;
/// How many credited bundle rows past the per-cell coverage queue a
/// compaction round (`CELLD_LTX_COMPACTION_MIN_TXIDS`, 256 in production,
/// scaled to the simulator's short histories).
const COMPACTION_MIN_WRITES: usize = 4;

/// A node's disk: the database files no process has open.
#[derive(Default)]
pub(super) struct Disk {
    live: BTreeMap<(String, Epoch), Vec<WriteId>>,
    /// Eviction snapshots (`db.evicted`): databases an idle eviction or a
    /// cleanup closed once the bucket held all of them. The next activation
    /// here may open one in place of a bucket read.
    evicted: BTreeMap<(String, Epoch), Evicted>,
    /// What this machine keeps as a follower of other nodes' logs.
    pub(super) log: FollowerDisk,
}

struct Evicted {
    content: Vec<WriteId>,
    /// Where the chain in the bucket ends that this is, if the close proved it.
    end: Option<End>,
}

impl Disk {
    /// Delete every live file but these, the databases the process holds
    /// open (`prune_stale_live`). Eviction snapshots stay, and are still
    /// listed: the prune succeeds only if what remains is exactly `keep`.
    pub(super) fn prune_except(&mut self, keep: &[(String, Epoch)]) -> bool {
        self.live.retain(|key, _| keep.contains(key));
        self.evicted.keys().all(|key| keep.contains(key))
    }
}

/// What an epoch that ended without its final upload left
/// (`RetainedTail`): how far it may have acknowledged, and how far the
/// bucket covers it, which an upload or a bundle in flight when it ended
/// still raises.
#[derive(Clone, Copy)]
pub(super) struct Tail {
    acked: usize,
    durable: usize,
}

impl Tail {
    /// The bucket covers all it may have acknowledged: a reopen need not
    /// wait for it (`all_fragment_rows_tiered`).
    pub(super) fn tiered(&self) -> bool {
        self.durable >= self.acked
    }
}

/// A cell's open database on one node, at one epoch.
pub(super) struct Replica {
    content: Vec<WriteId>,
    /// The checker's name for this database's history (`Checker::committed`).
    lineage: usize,
    /// Length when the epoch opened: the chain it was restored from.
    start_len: usize,
    /// Where that chain ends. The epoch has no object until a write (`Cell::began`).
    began: Option<End>,
    /// Length the bucket is known to hold for this epoch in its prefix.
    uploaded: usize,
    /// Length a credited bundle flush covers (`durable_txid`): durable for
    /// the output gate, but not in the per-cell layout a restore reads.
    bundled: usize,
    /// Length a compaction folded into the per-cell prefix
    /// (`compacted_txid`): with `uploaded`, the per-cell coverage
    /// (`percell_coverage`).
    compacted: usize,
    /// A compaction round is in flight (`queued`): one at a time.
    compacting: bool,
    /// Length every follower of the process's log confirmed holding.
    fleet: usize,
    uploading: bool,
    /// The longest upload begun so far, and when it began on the monotonic
    /// clock: production's `capture_seq` and `capture_started_ms`.
    capture_len: u64,
    capture_started_ms: u64,
    /// How many writes the loops were asked to bring to the followers or to the bucket
    /// (`req_seq`), and since when there is one more.
    asked: usize,
    unasked_ms: Option<u64>,
    /// How far the capture of a large write came, and how many writes are packed. Only
    /// with rounds.
    captures: Furthest,
    packed: u64,
    /// The large transaction that the bucket does not have yet.
    large: Option<Large>,
    /// How far the parts came, as production counts it (`Cell::uploads`), and as it is.
    uploads: Furthest,
    moved_ms: u64,
    truly_moved_ms: u64,
    /// Proofs waiting for `uploaded` to reach a position.
    waiters: Vec<Waiter>,
    /// Each waiter's pending deadline, cancelled once it is answered.
    deadlines: BTreeMap<OpId, AgendaKey>,
    /// A clean stop under way.
    pub(super) stop: Option<Stop>,
    /// Opened paged and still filling in the background: it reads the
    /// chain it restored, so epoch GC leaves the cell alone
    /// (`pinned_reads`).
    filling: bool,
}

/// An upload in parts. The next try begins with the same transaction, whatever was
/// written since, and stops at the same part until the bucket is well again.
#[derive(Clone, Copy)]
struct Large {
    len: u64,
    parts: u64,
    /// The bucket refuses this part until then.
    refused: Option<(u64, u64)>,
}

/// A durability proof someone is waiting on. Production waits for an
/// eviction's proof as for an output gate's (`wait_for_durability_ticket`),
/// so both move their deadline the same way; only the answer differs.
struct Waiter {
    op: OpId,
    /// Its ticket is the position to prove.
    wait: ProofWait,
    /// The same without the planted bugs, for the judge.
    truly: ProofWait,
    asker: Asker,
}

/// Who waits on a proof, and so which event answers it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Asker {
    /// The output gate, for one response (`AwaitDurable`).
    Gate,
    /// An eviction, for every write committed so far (`EnsureDurable`).
    Evict,
}

impl Waiter {
    fn position(&self) -> u64 {
        self.wait.ticket
    }

    /// The event that answers this proof.
    fn answer(&self, result: Result<u64, Failure>) -> Event {
        self.answer_from(result, ProofSource::Bucket)
    }

    /// The event that answers this proof, proved by `source`.
    fn answer_from(&self, result: Result<u64, Failure>, source: ProofSource) -> Event {
        let op = self.op;
        match self.asker {
            Asker::Gate => Event::DurableReached { op, result, source },
            Asker::Evict => Event::DurabilityChecked {
                op,
                result: result.map(|_| ()),
            },
        }
    }
}

/// The replicator's work for one process.
pub(super) enum ReplicaWork {
    /// The bucket confirmed an upload of `len` writes.
    Uploaded {
        cell: String,
        epoch: Epoch,
        len: usize,
    },
    /// An upload failed, or its answer was lost.
    UploadFailed { cell: String, epoch: Epoch },
    /// Upload whatever the bucket does not have yet.
    Upload { cell: String, epoch: Epoch },
    /// A write may have waited long enough for somebody who asks for its proof.
    Unasked { cell: String, epoch: Epoch },
    /// The bucket answers for one part of a large upload.
    Part {
        cell: String,
        epoch: Epoch,
        part: u64,
    },
    /// The replicator gives up on a proof.
    ProofDeadline {
        cell: String,
        epoch: Epoch,
        op: OpId,
    },
    /// A compaction round ended: the per-cell prefix holds `len` writes of
    /// the epoch, or nobody knows.
    Compacted {
        cell: String,
        epoch: Epoch,
        len: Option<usize>,
    },
    /// The bucket answered a restore's chain read, after any fold: with
    /// the chain, or refusing the restore.
    ChainRead {
        op: OpId,
        cell: String,
        epoch: Epoch,
        chain: Result<Option<Chain>, Failure>,
    },
    /// A paged cell's background fill completed.
    Filled { cell: String, epoch: Epoch },
}

impl World {
    pub(super) fn replica_work(&mut self, node: usize, work: ReplicaWork) {
        match work {
            ReplicaWork::Uploaded { cell, epoch, len } => self.uploaded(node, cell, epoch, len),
            ReplicaWork::UploadFailed { cell, epoch } => self.upload_failed(node, cell, epoch),
            ReplicaWork::Upload { cell, epoch } => self.upload(node, &cell, epoch),
            ReplicaWork::Unasked { cell, epoch } => self.unasked(node, &cell, epoch),
            ReplicaWork::Part { cell, epoch, part } => self.part(node, cell, epoch, part),
            ReplicaWork::ProofDeadline { cell, epoch, op } => {
                self.proof_deadline(node, cell, epoch, op)
            }
            ReplicaWork::ChainRead {
                op,
                cell,
                epoch,
                chain,
            } => self.chain_read(node, op, cell, epoch, chain),
            ReplicaWork::Filled { cell, epoch } => {
                let p = self.machines[node].proc_mut();
                if let Some(replica) = p.replicas.get_mut(&(cell, epoch)) {
                    replica.filling = false;
                }
            }
            ReplicaWork::Compacted { cell, epoch, len } => self.compacted(node, cell, epoch, len),
        }
    }

    /// The databases on the node's disk, as the startup scan reports them.
    pub(super) fn local_cells(&self, node: usize) -> Vec<LocalCell> {
        let disk = &self.machines[node].disk;
        let live = disk.live.keys().map(|key| (key, true));
        let evicted = disk.evicted.keys().map(|key| (key, false));
        live.chain(evicted)
            .map(|((cell, epoch), live)| LocalCell {
                id: cell.clone(),
                epoch: *epoch,
                live,
            })
            .collect()
    }

    /// A dead process's open databases go back to the disk as they were.
    pub(super) fn close_replicas(
        &mut self,
        node: usize,
        replicas: BTreeMap<(String, Epoch), Replica>,
    ) {
        for (key, replica) in replicas {
            self.machines[node].disk.live.insert(key, replica.content);
        }
    }

    /// Stop a cell's runtime and close its database, as `cause` says, `wait` from now.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn stop_runtime(
        &mut self,
        node: usize,
        op: OpId,
        cell: String,
        epoch: Epoch,
        cause: StopCause,
        bounded: bool,
        wait: u64,
    ) {
        let key = (cell, epoch);
        if let StopCause::Evict { .. } | StopCause::Cleanup = cause {
            // A clean stop uploads everything first, then closes. All but a
            // rebalance keep the closed database as an eviction snapshot
            // (`preserve_local: !rebalance`; a cleanup is `release`).
            if !self.machines[node].proc().replicas.contains_key(&key) {
                return self.deliver(node, 1 + wait, Event::RuntimeStopped { op });
            }
            return self.begin_stop(node, op, &key.0, epoch, cause, bounded, wait);
        }
        if cause == StopCause::Swap {
            // The runtime leaves its isolate; its database stays open, and
            // the core starts it again at the same epoch.
            self.machines[node].proc_mut().swapped.insert(key);
            let delay = wait + self.net_rng.range(1, 5);
            return self.deliver(node, delay, Event::RuntimeStopped { op });
        }
        if let Some(replica) = self.machines[node].proc_mut().replicas.remove(&key) {
            // Its proofs can no longer be given here.
            for waiter in &replica.waiters {
                let event = waiter.answer(Err(Failure::Ambiguous));
                self.deliver(node, 0, event);
            }
            for deadline in replica.deadlines.values() {
                self.cancel(*deadline);
            }
            if let Some(step) = replica.stop.as_ref().and_then(|stop| stop.step) {
                self.cancel(step);
            }
            // What the log shipped or a bundle covers may be acknowledged
            // and is not in the per-cell layout yet: keep it as a tail
            // (`note_undrained_tail`).
            let acked = self.shipped_len(node, &key.0, epoch).max(replica.bundled);
            if acked > replica.uploaded.max(replica.compacted) {
                let durable = replica.uploaded.max(replica.bundled);
                let tail = Tail { acked, durable };
                self.machines[node]
                    .proc_mut()
                    .tails
                    .insert(key.clone(), tail);
            }
            match cause {
                // The node lost its authority: close in place, with no
                // final upload. The file stays on disk.
                StopCause::Fence => {
                    self.machines[node].disk.live.insert(key, replica.content);
                }
                // A durability proof failed, so this database may hold
                // writes the bucket never got and the client was told
                // failed. Keep nothing; the next activation restores.
                StopCause::Reset => {}
                StopCause::Evict { .. } | StopCause::Cleanup | StopCause::Swap => unreachable!(),
            }
        }
        let delay = wait + self.net_rng.range(1, 5);
        self.deliver(node, delay, Event::RuntimeStopped { op });
    }

    pub(super) fn restore(&mut self, node: usize, op: OpId, cell: String, spec: RestoreSpec) {
        if spec.resume_local {
            // A clean reload: open the predecessor's file where it is.
            let file = self.machines[node]
                .disk
                .live
                .remove(&(cell.clone(), spec.epoch));
            let delay = self.net_rng.range(1, 5);
            let Some(content) = file else {
                let result = Err(Failure::Definite);
                return self.deliver(node, delay, Event::RestoreCompleted { op, result });
            };
            self.stats.resumed += 1;
            let who = self.who(node);
            (self.checker).opened_in_place(&who, &cell, spec.epoch, self.next_write);
            self.judge_resume(node, &cell, spec.epoch);
            self.open_replica(node, cell.clone(), spec.epoch, content, true);
            let event = self.restore_completed(node, op, &cell, spec.epoch, false);
            return self.deliver(node, delay, event);
        }
        if spec.fresh {
            // Epoch one of a new cell: there is nothing to restore.
            self.open_replica(node, cell.clone(), spec.epoch, Vec::new(), false);
            let delay = self.net_rng.range(1, 5);
            let event = self.restore_completed(node, op, &cell, spec.epoch, false);
            self.deliver(node, delay, event);
        } else if let Some(key) = self.snapshot(node, &cell, &spec) {
            // A reuse may fail (`Faults::reuse_failures`), from a stream of
            // its own: the rename or the open fails, and the file stays.
            let chaos = self.in_chaos();
            if self.chances.reuse.fires(chaos) {
                let delay = self.net_rng.range(1, 5);
                let event = Event::RestoreCompleted {
                    op,
                    result: Err(Failure::Definite),
                };
                return self.deliver(node, delay, event);
            }
            // The snapshot an eviction here left is the previous epoch's
            // database: renamed into place, with no bucket read and no fold.
            let snapshot = self.machines[node].disk.evicted.remove(&key);
            let Evicted { content, end } = snapshot.expect("the snapshot found above");
            self.stats.reused += 1;
            let len = content.len();
            self.store.reused(&cell, spec.epoch, len);
            // A large database goes on with its chain, a small one begins another.
            let goes_on = end.filter(|_| len > 0 && self.config.paged > 0.0);
            if let Some(end) = goes_on.filter(|_| self.page_rng.chance(self.config.paged)) {
                self.stats.went_on += 1;
                self.store.goes_on(&cell, spec.epoch, end, len);
            }
            self.open_replica(node, cell.clone(), spec.epoch, content, false);
            self.replica_mut(node, &cell, spec.epoch).began = end;
            let delay = self.net_rng.range(1, 5);
            let event = self.restore_completed(node, op, &cell, spec.epoch, true);
            self.deliver(node, delay, event);
        } else {
            let epoch = spec.epoch;
            let fold = (self.machines[node].proc().tails.keys()).any(|(c, _)| *c == cell);
            let req = StoreReq::ReadChain {
                op,
                cell,
                epoch,
                fold,
            };
            self.store_call(node, req);
        }
    }

    /// The eviction snapshot on the disk a restore may open instead of
    /// reading the bucket: the previous epoch's, unless the cell was taken
    /// over (`previous_epoch_reusable`).
    fn snapshot(&self, node: usize, cell: &str, spec: &RestoreSpec) -> Option<(String, Epoch)> {
        let evicted = &self.machines[node].disk.evicted;
        let key = if self.config.mutation == Some(Mutation::StaleSnapshot) {
            // The planted bug takes the newest snapshot of any earlier
            // epoch, even after a takeover.
            let below = (cell.to_string(), 0)..(cell.to_string(), spec.epoch);
            evicted.range(below).next_back()?.0.clone()
        } else if previous_epoch_reusable(spec.epoch, spec.took_over) {
            (cell.to_string(), spec.epoch - 1)
        } else {
            return None;
        };
        evicted.contains_key(&key).then_some(key)
    }

    /// The bucket answered a restore. Open the database it describes.
    pub(super) fn chain_read(
        &mut self,
        node: usize,
        op: OpId,
        cell: String,
        epoch: Epoch,
        chain: Result<Option<Chain>, Failure>,
    ) {
        // The fold applied with the read: the cell's tails are gone, as
        // `fold_cell`'s success clears its `dirty_tails` entry before
        // `epoch_chain` runs.
        (self.machines[node].proc_mut().tails).retain(|(c, _), _| *c != cell);
        let chain = match chain {
            Ok(chain) => chain,
            Err(failure) => {
                let result = Err(failure);
                return self.drive(node, Event::RestoreCompleted { op, result });
            }
        };
        // A paged activation (`CELLD_LTX_PAGED`) faults the chain in on
        // demand, and its epoch continues the chain from the cut instead of
        // opening at the first position. Its marker comes with its first write
        // and names the epoch it continues, the chain's newest.
        let whole = chain.as_ref().filter(|chain| !chain.writes.is_empty());
        let paged =
            whole.is_some() && self.config.paged > 0.0 && self.page_rng.chance(self.config.paged);
        if let Some(chain) = whole.filter(|_| paged) {
            self.stats.paged += 1;
            (self.store).goes_on(&cell, epoch, chain.end(), chain.writes.len());
        }
        self.open_restored(node, op, cell.clone(), epoch, chain, paged);
        if paged {
            let fill_ms = self.page_rng.range(200, 10_000);
            let filled = ReplicaWork::Filled { cell, epoch };
            self.work(node, fill_ms, Work::Replica(filled));
        }
    }

    /// Open a database the bucket restored, `None` when it held nothing,
    /// and tell the core. A paged one is `filling` from the start, before
    /// the core can stop it.
    fn open_restored(
        &mut self,
        node: usize,
        op: OpId,
        cell: String,
        epoch: Epoch,
        chain: Option<Chain>,
        filling: bool,
    ) {
        let restored = chain.is_some();
        self.stats.restored += 1;
        let began = chain.as_ref().map(Chain::end);
        let content = chain.map_or(Vec::new(), |chain| chain.writes);
        self.open_replica(node, cell.clone(), epoch, content, false);
        let replica = self.replica_mut(node, &cell, epoch);
        replica.filling = filling;
        replica.began = began;
        let event = self.restore_completed(node, op, &cell, epoch, restored);
        self.drive(node, event);
    }

    /// Open `cell` at `epoch` with `content`: read from the bucket, or
    /// `resumed` from the predecessor's file by a clean reload.
    fn open_replica(
        &mut self,
        node: usize,
        cell: String,
        epoch: Epoch,
        content: Vec<WriteId>,
        resumed: bool,
    ) {
        // Opening an epoch replaces any file a dead process left for it.
        self.machines[node].disk.live.remove(&(cell.clone(), epoch));
        let name = self.machines[node].name.clone();
        let lineage = self
            .checker
            .replica_opened(self.t, &name, &cell, epoch, &content, resumed);
        let len = content.len();
        let replica = Replica {
            content,
            lineage,
            start_len: len,
            began: None,
            // What it opened with is already in the bucket, below this epoch.
            uploaded: len,
            bundled: 0,
            compacted: 0,
            compacting: false,
            fleet: 0,
            uploading: false,
            capture_len: 0,
            capture_started_ms: 0,
            asked: len,
            unasked_ms: None,
            captures: Furthest::default(),
            packed: 0,
            large: None,
            uploads: Furthest::default(),
            moved_ms: 0,
            truly_moved_ms: 0,
            waiters: Vec::new(),
            deadlines: BTreeMap::new(),
            stop: None,
            filling: false,
        };
        self.machines[node]
            .proc_mut()
            .replicas
            .insert((cell, epoch), replica);
    }

    /// A handler commits one write. Returns the write and its position, or
    /// `None` when the epoch has no open database here.
    pub(super) fn commit_write(
        &mut self,
        node: usize,
        cell: &str,
        epoch: Epoch,
    ) -> Option<(WriteId, u64)> {
        let replica = self.machines[node]
            .proc_mut()
            .replicas
            .get_mut(&(cell.to_string(), epoch))?;
        let write = self.next_write;
        self.next_write += 1;
        replica.content.push(write);
        let position = replica.content.len() as u64;
        let lineage = replica.lineage;
        self.checker.committed(cell, epoch, lineage, write);
        let mono = self.mono(node);
        let replica = self.replica_mut(node, cell, epoch);
        if replica.unasked_ms.is_none() {
            replica.unasked_ms = Some(mono);
            self.ask_later(node, cell, epoch, BACKGROUND_SYNC_MS);
        }
        Some((write, position))
    }

    /// Somebody waits for a proof, so all that the cell wrote goes with the next capture.
    fn ask(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let key = (cell.to_string(), epoch);
        let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(&key) else {
            return;
        };
        replica.unasked_ms = None;
        if replica.asked == replica.content.len() {
            return;
        }
        replica.asked = replica.content.len();
        self.pack_and_ship(node, cell, epoch, true);
        if self.upload_due(node, Upload::Commit) {
            self.upload(node, cell, epoch);
        }
    }

    fn ask_later(&mut self, node: usize, cell: &str, epoch: Epoch, delay: u64) {
        let cell = cell.to_string();
        let work = Work::Replica(ReplicaWork::Unasked { cell, epoch });
        self.work(node, delay, work);
    }

    /// Nobody may have asked for the oldest of these writes for a second
    /// (`Cell::ask_for_commits`).
    fn unasked(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let mono = self.mono(node);
        let key = (cell.to_string(), epoch);
        let replica = self.machines[node].proc().replicas.get(&key);
        let Some(since) = replica.and_then(|replica| replica.unasked_ms) else {
            return;
        };
        match (since + BACKGROUND_SYNC_MS).saturating_sub(mono) {
            0 => self.ask(node, cell, epoch),
            left => {
                let delay = self.agenda_ms(left);
                self.ask_later(node, cell, epoch, delay)
            }
        }
    }

    /// What a handler answering now has seen: every write in the epoch's
    /// database. `None` when the runtime was stopped and the database closed.
    pub(super) fn seen(&self, node: usize, cell: &str, epoch: Epoch) -> Option<&[WriteId]> {
        let key = (cell.to_string(), epoch);
        let replica = self.machines[node].proc().replicas.get(&key)?;
        Some(&replica.content)
    }

    /// The epoch's database length when it opened, and now.
    /// `None` when the runtime was stopped and the database closed.
    pub(super) fn positions(&self, node: usize, cell: &str, epoch: Epoch) -> Option<(u64, u64)> {
        let replica = self.machines[node]
            .proc()
            .replicas
            .get(&(cell.to_string(), epoch))?;
        Some((replica.start_len as u64, replica.content.len() as u64))
    }

    /// Every open database's writes are all in the bucket.
    pub(super) fn all_uploaded(&self, node: usize) -> bool {
        self.machines[node]
            .proc()
            .replicas
            .values()
            .all(|replica| !replica.uploading && replica.uploaded >= replica.content.len())
    }

    /// The output gate's proof: answer once the bucket holds `position`.
    pub(super) fn await_durable(
        &mut self,
        node: usize,
        op: OpId,
        cell: &str,
        epoch: Epoch,
        position: u64,
    ) {
        let waiter = self.waiter(node, op, position, Asker::Gate);
        if self.config.mutation == Some(Mutation::AckBeforeUpload) {
            return self.deliver(node, 1, waiter.answer(Ok(position)));
        }
        self.wait_for_upload(node, cell, epoch, waiter);
    }

    /// An eviction's proof: answer once the bucket holds every write
    /// committed so far.
    pub(super) fn ensure_durable(&mut self, node: usize, op: OpId, cell: &str, epoch: Epoch) {
        let position = self.machines[node]
            .proc()
            .replicas
            .get(&(cell.to_string(), epoch))
            .map_or(0, |replica| replica.content.len() as u64);
        let waiter = self.waiter(node, op, position, Asker::Evict);
        self.wait_for_upload(node, cell, epoch, waiter);
    }

    /// A proof of `position` asked for now, with one budget.
    fn waiter(&self, node: usize, op: OpId, position: u64, asker: Asker) -> Waiter {
        let wait = ProofWait::new(
            self.mono(node),
            position,
            PROOF_BUDGET_MS,
            OPERATION_DEADLINE_MS,
            asker == Asker::Evict,
        );
        Waiter {
            op,
            wait,
            truly: wait,
            asker,
        }
    }

    fn wait_for_upload(&mut self, node: usize, cell: &str, epoch: Epoch, waiter: Waiter) {
        let evict = waiter.asker == Asker::Evict;
        let kick = self.upload_due(node, Upload::Wait { evict });
        let Some(replica) = self.machines[node]
            .proc_mut()
            .replicas
            .get_mut(&(cell.to_string(), epoch))
        else {
            // No open database here: there is nothing to prove from.
            let event = waiter.answer(Err(Failure::Ambiguous));
            return self.deliver(node, 1, event);
        };
        let op = waiter.op;
        replica.waiters.push(waiter);
        let deadline = Work::Replica(ReplicaWork::ProofDeadline {
            cell: cell.to_string(),
            epoch,
            op,
        });
        // A proof's deadline only ever moves later, so its first wake is at
        // the earliest it can be: one budget from now.
        let key = self.work(node, PROOF_BUDGET_MS, deadline);
        self.replica_mut(node, cell, epoch)
            .deadlines
            .insert(op, key);
        self.ask(node, cell, epoch);
        self.settle_proofs(node, cell, epoch);
        if kick {
            self.upload(node, cell, epoch);
        }
    }

    /// Every follower now holds `fleet` writes of the cell epoch.
    pub(super) fn fleet_reached(&mut self, node: usize, cell: &str, epoch: Epoch, fleet: usize) {
        let key = (cell.to_string(), epoch);
        if let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(&key) {
            replica.fleet = replica.fleet.max(fleet);
            self.settle_proofs(node, cell, epoch);
        }
    }

    /// A proof ran out of time.
    pub(super) fn proof_deadline(&mut self, node: usize, cell: String, epoch: Epoch, op: OpId) {
        let mono = self.mono(node);
        let rounds = self.packs_in_rounds();
        let p = self.machines[node].proc_mut();
        let node_proof_ms = p.node_proof_ms;
        let Some(replica) = p.replicas.get_mut(&(cell.clone(), epoch)) else {
            return;
        };
        let event = if let Some(i) = replica.waiters.iter().position(|w| w.op == op) {
            replica.deadlines.remove(&op);
            // As production does on every wake: recompute, and fail only
            // a deadline still in the past.
            let progress = ProofProgress {
                node_proof_ms,
                capture_seq: replica.capture_len,
                capture_started_ms: replica.capture_started_ms,
                packed_seq: match rounds {
                    true => replica.packed,
                    false => replica.capture_len,
                },
                captures_ms: replica.captures.at_ms(),
                uploads_ms: replica.moved_ms,
            };
            let truth = ProofProgress {
                uploads_ms: replica.truly_moved_ms,
                ..progress
            };
            let resting = ProofProgress {
                uploads_ms: 0,
                ..progress
            };
            let waiter = &mut replica.waiters[i];
            let mut still = waiter.truly;
            let deadline = waiter.wait.deadline(&progress);
            let late = mono >= waiter.truly.deadline(&truth);
            if mono < deadline {
                self.stats.long_proofs += u64::from(mono >= still.deadline(&resting));
                if late {
                    let who = self.who(node);
                    self.checker.waits_without_progress(self.t, &who, &cell);
                }
                let work = Work::Replica(ReplicaWork::ProofDeadline {
                    cell: cell.clone(),
                    epoch,
                    op,
                });
                let delay = self.agenda_ms(deadline - mono);
                let key = self.work(node, delay, work);
                self.replica_mut(node, &cell, epoch)
                    .deadlines
                    .insert(op, key);
                return;
            }
            let waiter = replica.waiters.remove(i);
            if waiter.asker == Asker::Gate {
                self.judge_refused(node, &cell, epoch, waiter.wait.started_ms);
            }
            waiter.answer(Err(Failure::Ambiguous))
        } else {
            return;
        };
        self.drive(node, event);
    }

    /// The capture of the first `writes` begins.
    pub(super) fn capture_begins(&mut self, node: usize, key: &(String, Epoch), writes: usize) {
        let mono = self.mono(node);
        let forgets = self.config.mutation == Some(Mutation::LaterWriteMoves);
        let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(key) else {
            return;
        };
        let len = writes as u64;
        if len > replica.capture_len {
            // A retry of the same writes keeps the budget it already spent.
            replica.capture_len = len;
            replica.capture_started_ms = mono;
            for waiter in &mut replica.waiters {
                let progress = ProofProgress {
                    capture_seq: len,
                    capture_started_ms: mono,
                    ..ProofProgress::default()
                };
                waiter.truly.deadline(&progress);
                if forgets {
                    let of = &waiter.wait;
                    let (ticket, fixed) = (of.ticket, of.fixed);
                    waiter.wait = ProofWait::new(mono, ticket, PROOF_BUDGET_MS, u64::MAX, fixed);
                }
                waiter.wait.deadline(&progress);
            }
        }
    }

    /// The capture of the first `writes` came to `amount`.
    pub(super) fn captured(
        &mut self,
        node: usize,
        key: &(String, Epoch),
        writes: usize,
        amount: u64,
        mono: u64,
    ) {
        if let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(key) {
            replica.captures.note(writes as u64, amount, mono);
        }
    }

    pub(super) fn capture_ends(&mut self, node: usize, key: &(String, Epoch), writes: usize) {
        if let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(key) {
            replica.packed = replica.packed.max(writes as u64);
        }
    }

    /// Upload the epoch's database if the bucket is behind it and no upload
    /// is in flight. One upload at a time; its answer starts the next.
    pub(super) fn upload(&mut self, node: usize, cell: &str, epoch: Epoch) {
        // A packing has the database.
        let waits = self.is_packed_now(node, Some((cell, epoch)));
        let Some(replica) = self.machines[node]
            .proc_mut()
            .replicas
            .get_mut(&(cell.to_string(), epoch))
        else {
            return;
        };
        if replica.uploading || replica.content.len() <= replica.uploaded {
            return;
        }
        // The planted bug does not see the first writes of an epoch, which the followers
        // have and confirm.
        if self.config.mutation == Some(Mutation::WriteTakenForNone)
            && replica.began.is_some()
            && replica.uploaded == replica.start_len
        {
            return;
        }
        if waits {
            let cell = cell.to_string();
            let again = Work::Replica(ReplicaWork::Upload { cell, epoch });
            self.work(node, PACKED_NOW_MS, again);
            return;
        }
        replica.uploading = true;
        let len = replica.content.len() as u64;
        let known = replica.large;
        let key = (cell.to_string(), epoch);
        self.capture_begins(node, &key, len as usize);
        self.capture_ends(node, &key, len as usize);
        self.upload_takes(node, &key, len as usize);
        if let Some(parts) = self.direct_parts(node, &key) {
            let refused = None;
            let large = Large {
                len,
                parts,
                refused,
            };
            self.replica_mut(node, cell, epoch).large = known.or(Some(large));
            return self.next_part(node, cell, epoch, 1);
        }
        if self.config.large_uploads > 0.0 {
            let large = known.or_else(|| self.draw_large(len));
            self.replica_mut(node, cell, epoch).large = large;
            if large.is_some() {
                return self.next_part(node, cell, epoch, 1);
            }
        }
        self.upload_whole(node, cell, epoch);
    }

    /// The request that ends an upload, or all of a small one.
    fn upload_whole(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let early = self.config.mutation == Some(Mutation::UploadCountsEarly);
        if early && self.uploads_alone(node) {
            let replica = self.replica_mut(node, cell, epoch);
            replica.uploaded = replica.content.len();
            self.settle_proofs(node, cell, epoch);
        }
        let req = StoreReq::Upload {
            cell: cell.to_string(),
            epoch,
            content: self.replica_mut(node, cell, epoch).content.clone(),
        };
        self.store_call(node, req);
    }

    /// How long an upload can move.
    pub(super) fn longest_upload_ms(&self) -> u64 {
        match self.config.large_uploads > 0.0 {
            true => MOST_PARTS * PART_MS,
            false => 0,
        }
        .saturating_add(self.longest_packing_ms())
    }

    fn draw_large(&mut self, len: u64) -> Option<Large> {
        if !self.part_rng.chance(self.config.large_uploads) {
            return None;
        }
        let parts = self.part_rng.range(2, MOST_PARTS);
        let refused = self.part_rng.chance(0.3).then(|| {
            let part = self.part_rng.range(1, parts);
            let until = self.t + self.part_rng.range(5_000, 60_000);
            // The fleet has to serve every cell some time after the end of the run.
            (part, until.min(self.config.duration_ms))
        });
        Some(Large {
            len,
            parts,
            refused,
        })
    }

    fn next_part(&mut self, node: usize, cell: &str, epoch: Epoch, part: u64) {
        let delay = self.part_rng.range(200, PART_MS);
        let cell = cell.to_string();
        self.work(
            node,
            delay,
            Work::Replica(ReplicaWork::Part { cell, epoch, part }),
        );
    }

    /// The bucket took a part, or refuses it, and then the upload begins again.
    fn part(&mut self, node: usize, cell: String, epoch: Epoch, part: u64) {
        let mono = self.mono(node);
        let t = self.t;
        let repeats = self.config.mutation == Some(Mutation::RepeatedPartMoves);
        let key = (cell.clone(), epoch);
        let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(&key) else {
            return;
        };
        // A stop has taken the upload over, or another one runs.
        let Some(large) = replica.large.filter(|_| replica.uploading) else {
            return;
        };
        if (large.refused).is_some_and(|(refused, until)| part == refused && t < until) {
            self.stats.refused_parts += 1;
            return self.upload_failed(node, cell, epoch);
        }
        replica.uploads.note(large.len, part, mono);
        if replica.uploads.at_ms() > replica.truly_moved_ms {
            self.upload_moved_at = t;
        }
        replica.truly_moved_ms = replica.uploads.at_ms();
        replica.moved_ms = if repeats {
            mono
        } else {
            replica.truly_moved_ms
        };
        if part < large.parts {
            return self.next_part(node, &cell, epoch, part + 1);
        }
        self.upload_whole(node, &cell, epoch);
    }

    /// A bundle flush landed and was `credited`: the gate may count the
    /// rows it carried as durable.
    pub(super) fn bundled(&mut self, node: usize, rows: Vec<(String, Epoch, usize)>) {
        let mono = self.mono(node);
        let p = self.machines[node].proc_mut();
        p.node_proof_ms = p.node_proof_ms.max(mono);
        let who = self.who(node);
        for (cell, epoch, len) in rows {
            self.checker
                .bundle_credited(self.t, &who, &cell, epoch, len);
            let key = (cell.clone(), epoch);
            let p = self.machines[node].proc_mut();
            if let Some(tail) = p.tails.get_mut(&key) {
                tail.durable = tail.durable.max(len);
            }
            if let Some(replica) = p.replicas.get_mut(&key) {
                replica.bundled = replica.bundled.max(len);
                self.settle_proofs(node, &cell, epoch);
                self.compact_due(node, &cell, epoch);
            }
        }
    }

    /// Queue a compaction round if credited bundles cover enough rows past
    /// the per-cell coverage (`maybe_queue_compaction`): it folds this
    /// session's bundle rows of the epoch into its per-cell prefix.
    fn compact_due(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let Some(session) = self.log_session(node) else {
            return;
        };
        let p = self.machines[node].proc_mut();
        let Some(replica) = p.replicas.get_mut(&(cell.to_string(), epoch)) else {
            return;
        };
        let covered = replica.uploaded.max(replica.compacted);
        if replica.compacting || replica.bundled < covered + COMPACTION_MIN_WRITES {
            return;
        }
        replica.compacting = true;
        let req = StoreReq::Compact {
            session,
            cell: cell.to_string(),
            epoch,
        };
        self.store_call(node, req);
    }

    /// A compaction round ended.
    fn compacted(&mut self, node: usize, cell: String, epoch: Epoch, len: Option<usize>) {
        let p = self.machines[node].proc_mut();
        let Some(replica) = p.replicas.get_mut(&(cell, epoch)) else {
            return;
        };
        replica.compacting = false;
        if let Some(len) = len {
            replica.compacted = replica.compacted.max(len);
        }
    }

    /// What the per-cell layout holds of the cell epoch, as far as this
    /// process knows (`percell_coverage`), if it holds the epoch open.
    pub(super) fn percell_here(&self, node: usize, cell: &str, epoch: Epoch) -> Option<usize> {
        let replicas = &self.machines[node].proc().replicas;
        (replicas.get(&(cell.to_string(), epoch))).map(|r| r.uploaded.max(r.compacted))
    }

    /// How much of the cell epoch the bucket covers for this process: its
    /// uploads and its credited bundles (`durable_txid`).
    pub(super) fn durable_here(&self, node: usize, cell: &str, epoch: Epoch) -> usize {
        let replicas = &self.machines[node].proc().replicas;
        (replicas.get(&(cell.to_string(), epoch))).map_or(0, |r| r.uploaded.max(r.bundled))
    }

    /// How many writes of a cell epoch the bucket has for sure, also when its database is
    /// closed here.
    pub(super) fn durable_len(&self, node: usize, key: &(String, Epoch)) -> usize {
        let p = self.machines[node].proc();
        match (p.replicas.get(key), p.tails.get(key)) {
            (Some(replica), _) => replica.uploaded.max(replica.bundled),
            (None, Some(tail)) => tail.durable,
            (None, None) => self.store.percell_len(&key.0, key.1),
        }
    }

    /// Whether the epoch has more in its first `len` writes than it opened with.
    pub(super) fn wrote(&self, node: usize, key: &(String, Epoch), len: usize) -> bool {
        let replica = self.machines[node].proc().replicas.get(key);
        replica.is_some_and(|replica| len > replica.start_len)
    }

    /// Each open database: how many writes it has, and how many of them are in the bucket.
    pub(super) fn brought(&self, node: usize) -> Vec<((String, Epoch), usize, usize)> {
        let replicas = self.machines[node].proc().replicas.iter();
        let brought = |(key, r): (&(String, Epoch), &Replica)| {
            (key.clone(), r.content.len(), r.uploaded.max(r.bundled))
        };
        replicas.map(brought).collect()
    }

    /// The rows the next bundle flush carries: each open database with
    /// writes past what the bucket covers (`req_seq > synced_seq`).
    pub(super) fn flush_rows(&self, node: usize) -> Vec<Row> {
        (self.machines[node].proc().replicas.iter())
            .filter(|(_, r)| r.asked > r.uploaded.max(r.bundled))
            .map(|((cell, epoch), r)| (cell.clone(), *epoch, r.content.clone()))
            .collect()
    }

    /// An upload failed, or nobody knows whether it applied. Upload again
    /// after a backoff: an upload is idempotent. A stop that publishes
    /// fails its attempt instead.
    pub(super) fn upload_failed(&mut self, node: usize, cell: String, epoch: Epoch) {
        if let Some(replica) = self.machines[node]
            .proc_mut()
            .replicas
            .get_mut(&(cell.clone(), epoch))
        {
            replica.uploading = false;
            if self.packs_in_rounds() {
                self.upload_refused(node);
            }
            // A stop's attempt fails with it, and its next attempt uploads.
            if self.stop_upload_failed(node, &cell, epoch) {
                return;
            }
            let delay = self.net_rng.range(50, 300);
            self.work(
                node,
                delay,
                Work::Replica(ReplicaWork::Upload { cell, epoch }),
            );
        }
    }

    /// The bucket confirmed an upload of `len` writes.
    pub(super) fn uploaded(&mut self, node: usize, cell: String, epoch: Epoch, len: usize) {
        // A proof landed: the node is making progress (`note_proof`).
        let mono = self.mono(node);
        let p = self.machines[node].proc_mut();
        p.node_proof_ms = p.node_proof_ms.max(mono);
        let key = (cell.clone(), epoch);
        if p.tails.get(&key).is_some_and(|tail| tail.acked <= len) {
            p.tails.remove(&key);
        }
        if let Some(replica) = self.machines[node]
            .proc_mut()
            .replicas
            .get_mut(&(cell.clone(), epoch))
        {
            replica.uploading = false;
            replica.large = None;
            replica.uploaded = replica.uploaded.max(len);
            let stopping = replica.stop.is_some();
            if self.packs_in_rounds() {
                self.went_up(node, &key, len);
            }
            self.settle_proofs(node, &cell, epoch);
            if self.upload_due(node, Upload::Landed { stopping }) {
                self.upload(node, &cell, epoch);
            }
        }
    }

    /// Every cell epoch whose database the process on `node` holds open.
    pub(super) fn open_epochs(&self, node: usize) -> Vec<(String, Epoch)> {
        self.machines[node]
            .proc()
            .replicas
            .keys()
            .cloned()
            .collect()
    }

    /// Every open database that is not stopping (`resident_epochs`).
    pub(super) fn resident_epochs(&self, node: usize) -> Vec<(String, Epoch)> {
        let replicas = &self.machines[node].proc().replicas;
        (replicas.iter())
            .filter(|(_, replica)| replica.stop.is_none())
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Whether the open database of `cell` at `epoch` was paged in and its
    /// background fill has not completed.
    pub(super) fn filling(&self, node: usize, cell: &str, epoch: Epoch) -> bool {
        let replicas = &self.machines[node].proc().replicas;
        (replicas.get(&(cell.to_string(), epoch))).is_some_and(|replica| replica.filling)
    }

    /// The open database of `cell` at `epoch`, which the caller knows is
    /// there.
    pub(super) fn replica_mut(&mut self, node: usize, cell: &str, epoch: Epoch) -> &mut Replica {
        let key = (cell.to_string(), epoch);
        self.machines[node]
            .proc_mut()
            .replicas
            .get_mut(&key)
            .expect("an open database")
    }

    /// Answer every proof the bucket now covers, and finish a stop whose
    /// final upload landed. Answers are scheduled, not driven, because this
    /// can run inside `execute`.
    pub(super) fn settle_proofs(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let key = (cell.to_string(), epoch);
        let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(&key) else {
            return;
        };
        // The planted bug takes an epoch without an object for one without a write, when
        // it stops.
        let forgets = self.config.mutation == Some(Mutation::WriteTakenForNone)
            && replica.uploaded == replica.start_len
            && replica.stop.as_ref().is_some_and(Stop::publishing);
        let uploaded = match forgets {
            true => replica.content.len() as u64,
            false => replica.uploaded as u64,
        };
        let durable = replica.uploaded.max(replica.bundled) as u64;
        let fleet = replica.fleet as u64;
        let mut answers = Vec::new();
        let mut settled = Vec::new();
        let mut fleet_proved = false;
        replica.waiters.retain(|waiter| {
            // Either proof releases it; the fleet's is preferred, as it
            // spares the ownership read (`wait_for_durability_ticket`).
            let answer = if waiter.position() <= fleet {
                fleet_proved = true;
                waiter.answer_from(Ok(fleet), ProofSource::Fleet)
            } else if waiter.position() <= durable {
                waiter.answer(Ok(durable))
            } else {
                return true;
            };
            answers.push(answer);
            settled.extend(replica.deadlines.remove(&waiter.op));
            false
        });
        if fleet_proved {
            self.stats.fleet_proofs += 1;
        }
        let Some(replica) = self.machines[node].proc_mut().replicas.get_mut(&key) else {
            return;
        };
        let published = (replica.stop.as_ref())
            .filter(|stop| stop.publishing())
            .filter(|_| uploaded >= replica.content.len() as u64)
            .map(|stop| (stop.op, stop.snapshot, stop.step, stop.evict));
        let (len, written) = (
            replica.content.len(),
            replica.content.len() > replica.start_len,
        );
        let began = replica.began;
        if let Some((op, snapshot, step, evict)) = published {
            if evict {
                self.judge_evicted(node, cell, epoch);
            }
            settled.extend(step);
            let replica = self.machines[node]
                .proc_mut()
                .replicas
                .remove(&key)
                .unwrap();
            for waiter in &replica.waiters {
                answers.push(waiter.answer(Err(Failure::Ambiguous)));
            }
            settled.extend(replica.deadlines.values());
            if snapshot {
                // Without a write the epoch has no object, and the chain still ends
                // where it did.
                let end = match (written, began) {
                    // The planted bug names the epoch that closes all the same.
                    (false, Some(end))
                        if self.config.mutation == Some(Mutation::CopyNamesItsEpoch) =>
                    {
                        Some(End { epoch, ..end })
                    }
                    (false, began) => began,
                    (true, _) => self.store.end(cell, epoch, len),
                };
                let content = replica.content;
                (self.machines[node].disk.evicted).insert(key, Evicted { content, end });
            }
            answers.push(Event::RuntimeStopped { op });
        }
        for deadline in settled {
            self.cancel(deadline);
        }
        for event in answers {
            self.deliver(node, 0, event);
        }
    }
}

impl World {
    /// A restore opened `cell` at `epoch`: report it with the alarm its
    /// database holds armed. Never covered, as in production: the open moved
    /// the alarm into this epoch, and no wake entry of this epoch can have
    /// landed yet.
    fn restore_completed(
        &mut self,
        node: usize,
        op: OpId,
        cell: &str,
        epoch: Epoch,
        restored: bool,
    ) -> Event {
        let content = self.seen(node, cell, epoch).expect("opened");
        let (read_at, at_ms) = (content.len() as u64, self.alarm_of(content, epoch).at_ms());
        let at_ms = at_ms.filter(|_| self.config.mutation != Some(Mutation::AlarmsUnreported));
        // The core takes it before the cell can fire.
        self.alarm_told(node, cell, (epoch, read_at), at_ms);
        let alarm = at_ms.map(|at_ms| RestoredAlarm {
            at_ms,
            covered: false,
        });
        Event::RestoreCompleted {
            op,
            result: Ok(RestoreOutcome { restored, alarm }),
        }
    }
}
