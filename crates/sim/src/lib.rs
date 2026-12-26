//! Deterministic simulation of the celld coordination core.
//!
//! `celld-logic` makes every decision and performs none of them. Each input
//! is an [`celld_logic::Event`] and each output is an
//! [`celld_logic::Effect`]. This crate runs several of those cores in one
//! thread, on one simulated clock, against one simulated bucket. It carries
//! out their effects the way the production shell (`crates/celld/actor.rs`)
//! does and turns the results into later events.
//!
//! A seed fixes the whole run, so a failing seed replays exactly.
//!
//! V8 is not part of the simulation. A cell is a scripted handler that may
//! commit one write, runs for a while, and answers through the output gate.
//! The properties the run is checked against are in `checks.rs` and `checks/`.

mod chain;
mod checks;
pub mod coverage;
pub mod known;
mod rng;
mod store;
mod world;

pub use checks::Violation;
pub use rng::Rng;
pub use world::sleep::{Middle, SleepStats};

/// One committed write. Every write in a run gets its own id, so whether a
/// write survived is a question of membership.
pub type WriteId = u64;

/// What one run varies.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub nodes: usize,
    pub cells: usize,
    /// Node lease lifetime. The core renews every third of it.
    pub ttl_ms: u64,
    /// Simulated time the run lasts.
    pub duration_ms: u64,
    /// Faults begin only before this instant. A clock step, like a node's
    /// skew, lasts: the clock it moved stays where it put it.
    pub chaos_ms: u64,
    pub faults: Faults,
    /// One-way latency to the bucket, drawn per request and per response.
    pub store_latency_ms: (u64, u64),
    /// Gap between client requests across the whole fleet.
    pub request_gap_ms: (u64, u64),
    /// Share of requests whose handler commits a write.
    pub write_probability: f64,
    /// Share of requests whose client gives up before it hears back.
    pub cancel_probability: f64,
    /// Share of requests whose handler upgrades them to a WebSocket.
    pub websocket_probability: f64,
    /// How long a client keeps a WebSocket open, and how often it sends on it.
    pub socket_life_ms: (u64, u64),
    pub message_gap_ms: (u64, u64),
    /// Share of handlers that call out to a third party mid-request.
    pub effect_probability: f64,
    /// Share of handlers that throw inside their turn, after any write they
    /// made. The error answer can quote what the handler read, so it
    /// reveals the cell's state as a success does (`FailedInTurn`).
    pub error_probability: f64,
    /// Share of writes that also set the cell's alarm, or clear it.
    pub alarm_probability: f64,
    /// Share of client sends that are top-level Worker requests, for no
    /// cell.
    pub worker_probability: f64,
    /// What the operator and the rest of each node do unprompted.
    pub operator: Operator,
    /// The core's residency cap: residents plus cells being activated.
    pub max_resident: usize,
    /// Cold activations one node runs at once.
    pub max_activations: usize,
    /// An evicted cell keeps its ownership record (`Sticky`) instead of
    /// being released to the fleet.
    pub sticky_eviction: bool,
    /// Give back a cell nobody has used for this long.
    pub idle_evict_ms: Option<u64>,
    /// A cell whose alarm is nearer than this stays in memory
    /// (`CELLD_ALARM_RESIDENT_MS`, an hour by default).
    pub alarm_resident_ms: u64,
    /// How far ahead a handler sets an alarm.
    pub alarm_ahead_ms: (u64, u64),
    /// Chance that a request leaves work behind that its activity waits for
    /// (`waitUntil`, a timer, a subrequest) up to `max_task_ms` after the answer, and
    /// that writes once at its end.
    pub long_tasks: f64,
    pub max_task_ms: u64,
    /// How long such work keeps its cell from falling asleep, from its start
    /// (`CELLD_PENDING_IO_HOLD_S`).
    pub pending_hold_ms: u64,
    /// Chance that a handler needs up to `max_handler_ms` before it answers, or streams
    /// its answer for as long.
    pub long_handlers: f64,
    pub max_handler_ms: u64,
    /// Chance that a handler is one long turn of its isolate, of up to `max_turn_ms`.
    pub long_turns: f64,
    pub max_turn_ms: u64,
    /// Chance that an eviction waits up to `max_container_ms` for a container.
    pub slow_containers: f64,
    pub max_container_ms: u64,
    /// Chance that one attempt of a clean stop fails, as when a file cannot be closed or
    /// moved. The next one comes after a pause that doubles.
    pub failing_stops: f64,
    /// How often in a minute the actor of a node is busy for up to `max_stall_ms`, while
    /// what it is told waits in its mailbox.
    pub stalls: f64,
    pub max_stall_ms: u64,
    /// Failed log recoveries in a row after which a cell's activation gives
    /// up (`CELLD_OWNER_LOG_RECOVERY_ATTEMPTS`, 240 by default: four minutes
    /// at one second apart, longer than a run).
    pub log_recovery_attempts: u32,
    /// Chance that a finished request leaves a background task behind
    /// that sets or clears its cell's alarm up to 3 s later, outside any
    /// activity.
    pub background_alarms: f64,
    /// Chance that an alarm handler waits, for longer than the core's
    /// operation deadline, before it commits. Only in the chaos window.
    pub long_alarms: f64,
    /// Report a declared loss of acknowledged writes before the audit, and
    /// fail the run on it unless pods are killed too: no two copies go at
    /// once when every pod drains.
    pub lossless: bool,
    /// The fleet posture (`CELLD_DURABILITY=fleet`): each process ships its
    /// writes to followers on other machines and acknowledges once they all
    /// hold them, and flushes to the bucket only every couple of seconds.
    pub fleet: bool,
    /// Cells one V8 heap may host (`MAX_CELLS_PER_ISOLATE` in
    /// `runtime.rs`, 32). A fleet this small fills more than one heap only
    /// with a lower limit.
    pub cells_per_heap: usize,
    /// Heaps before two cells share one (`cells_apart`), as for D1 databases. Zero for
    /// objects.
    pub heaps_apart: usize,
    /// The memory each process holds, and the machine it has. `None`
    /// reports no memory, so the core never sheds on pressure.
    pub memory: Option<Memory>,
    /// Epoch GC's grace (`CELLD_LTX_RETENTION_SECS`): owners delete the
    /// epoch prefixes below their restore chain's base once the newest
    /// upload into one is this old. `None` runs no epoch GC.
    pub epoch_gc_grace_ms: Option<u64>,
    /// The share of bucket restores that page their cell
    /// (`CELLD_LTX_PAGED`): the epoch continues the chain below it from the
    /// restored position instead of opening at the first one.
    pub paged: f64,
    /// The share of uploads that are large. One goes to the bucket in parts, each within
    /// seconds, and sometimes the bucket takes no more after one of them for a while.
    pub large_uploads: f64,
    /// The node packs what its cells write in rounds, and this share of the writes is large:
    /// its packing takes up to half a minute (`world/packing.rs`). At 0 there are no rounds,
    /// and a write is packed at once.
    pub packings: f64,
    /// A bug planted in the simulated shell or bucket.
    pub mutation: Option<Mutation>,
    /// Keep a human-readable line for every event and effect.
    pub trace: bool,
}

/// What a process's memory costs, in bytes. Its in-use memory is `base`,
/// plus `heap` for every V8 heap its cells' realms live in, plus `cell` for
/// every database it holds open: a cell's realm and its pages. The machine has `total`, so the core's ceiling is 80% of it and its
/// absolute cap 95% (`PressureConfig::from_limits`). A process's RSS is its
/// in-use memory: no allocator slack and no containers.
#[derive(Clone, Copy, Debug)]
pub struct Memory {
    pub total: u64,
    pub base: u64,
    pub heap: u64,
    pub cell: u64,
    /// The database of the first cell is larger than the machine. A process
    /// that has it open runs in a memory cgroup that the kernel fills with
    /// pages of that file, as it does for every file, up to just below the
    /// limit. It takes them back when the process needs the memory. Without
    /// this the core sees no cgroup.
    pub page_cache: bool,
}

impl Memory {
    const MB: u64 = 1 << 20;

    /// A machine whose ceiling a process crosses with somewhat more than
    /// `room` cells open in one heap, and whose shedding brings it back to
    /// `room`. Cells spread over more heaps fit fewer.
    pub fn with_room(room: u64) -> Self {
        let (base, heap, cell) = (256 * Self::MB, 64 * Self::MB, 128 * Self::MB);
        // The low watermark, 80% of the ceiling, sits half a cell above
        // `room` cells in one heap.
        let low = base + heap + cell * room + cell / 2;
        let ceiling = low * 5 / 4;
        Self {
            total: ceiling * 5 / 4,
            base,
            heap,
            cell,
            page_cache: false,
        }
    }
}

/// A known bug planted in the simulated shell or bucket, never in the core.
/// Each one breaks a promise the core relies on, so the check that guards
/// the matching property must fire. A check that stays quiet under its
/// mutation proves nothing when it stays quiet on real code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    /// The bucket applies every owner write whatever its guard, so two
    /// nodes can both win one epoch. Caught by `two-writers`.
    IgnoreCasGuard,
    /// An owner write answers `Applied` but never reaches the bucket. Caught
    /// by `unclaimed-runtime`.
    PhantomClaim,
    /// `Publish` answers success without registering the runtime. Caught by
    /// `local-without-runtime`.
    SkipPublish,
    /// `AwaitDurable` answers at once, before any upload. Caught by
    /// `ack-before-durable` and `read-before-durable`.
    AckBeforeUpload,
    /// A restore reads the prefix below the newest one, missing the last
    /// owner's writes. Caught by `lost-write`.
    StaleRestore,
    /// A read answers without telling the gate what it saw, so it can
    /// reveal writes that are not durable. Caught by `read-before-durable`.
    ReadsBypassGate,
    /// `VerifyOwnership` answers `Ok` without reading the owner record, so a
    /// node that lost the cell still acknowledges into its old epoch.
    /// Caught by `unverified-ack`, and by `late-ack` once a successor has
    /// opened.
    BlindVerify,
    /// The bucket rejects every owner write: nothing is unsafe, but no cell
    /// is ever served. Caught by `liveness`.
    RejectClaims,
    /// A restore loses the first write of its chain: a hole no database
    /// ever held. Caught by `torn-restore`.
    TornRestore,
    /// An owner write keeps the epoch the record already had. Caught by
    /// `epoch-reused`.
    StaleEpoch,
    /// Each process's monotonic clock runs at a quarter speed, so its core
    /// believes in its node lease long after peers think it expired. Caught
    /// by `stale-read`.
    SlowMonoClock,
    /// A WebSocket the core asks to close is reported closed but stays
    /// open. Caught by `evicted-pinned` when a drain then evicts its cell.
    PhantomSocketClose,
    /// The shell never tells the core about a cell's alarm: every report
    /// and every restore says there is none. Caught by `alarm-not-fired`.
    AlarmsUnreported,
    /// A follower confirms as many writes as it was sent, but fsyncs a
    /// different last write. Caught by `unverified-ack` and
    /// `fleet-proof-unbacked`, which compare what the fleet holds write for
    /// write, not only its length.
    FollowerCorrupts,
    /// A handler's error answer goes straight to its client, past the
    /// output gate, as it did before `FailedInTurn`. Caught by
    /// `read-before-durable`.
    ErrorsBypassGate,
    /// A wake entry write answers success but writes nothing. Caught by
    /// `uncovered-alarm` when the cell is then evicted, and by
    /// `crash-uncovered-alarm` when its process dies.
    LostWakeEntry,
    /// An eviction stops the runtime but leaves it in the registry. Caught
    /// by `evicted-but-serving`.
    StaleRegistry,
    /// `RecoverNodeLog` answers at once without recovering anything, so a
    /// takeover restores a bucket that lacks the dead owner's fleet-acked
    /// writes. Caught by `lost-write`.
    SkipLogRecovery,
    /// A follower accepts appends after recovery sealed it, so a stale
    /// owner can still prove writes through the fleet. Caught by
    /// `late-ack`.
    FollowerIgnoresSeal,
    /// A peer answers a handoff offer that it accepted the moment the offer
    /// arrives, at the next epoch, without claiming the cell. Caught by
    /// `unclaimed-handoff`.
    AcceptUnclaimed,
    /// A retirement certificate is raised to the alarm the core settled on
    /// without its proof: durable in the bucket, and owned. Its entries
    /// below go while the bucket may still hold an older alarm. Caught by
    /// `alarm-undiscoverable`.
    RetireUnproven,
    /// A restore opens the newest eviction snapshot of any earlier epoch,
    /// even after a takeover, so it misses what other owners wrote since.
    /// Caught by `lost-write`.
    StaleSnapshot,
    /// Epoch GC plans as if the owner's own epoch were the restore chain's
    /// base, without the listing that proves it, so it can delete the base a
    /// restore still needs. Caught by `base-deleted`.
    GcUnlisted,
    /// The collector deletes every wake entry it lists, retired or not.
    /// Caught by `alarm-undiscoverable`.
    CollectUnretired,
    /// A bundle flush counts as durable without the re-read that proves
    /// the session's log was still open when it landed, so a fenced leader
    /// releases writes no recovery drains. Caught by `bundle-credit-unheld`
    /// at the credit. A read released on it later fails
    /// `read-before-durable`, but only on schedules too fragile to pin.
    CreditAfterSeal,
    /// A degraded shipper reopens its log before the bucket holds what it
    /// shipped, so the new epoch's recovery finds no witness to the old
    /// epoch's fleet acks and needs none. Caught by `lost-write`.
    ReopenUntiered,
    /// A log that lost its last follower says that it has no fleet acks before
    /// the bucket holds what it shipped, so a recovery waits for nobody.
    /// Caught by `lost-write`.
    UnmarkUntiered,
    /// Recovery declares a bounded loss without waiting for the followers
    /// that might come back, forgiving writes their disks still hold.
    /// Caught by `unjustified-loss`.
    LossWithoutWaiting,
    /// A fleet proof credits the gate as soon as the followers confirm,
    /// without waiting for the lease write that marks the record as maybe
    /// having fleet acks. Caught by `credit-before-activation`.
    CreditBeforeActivation,
    /// Bundle GC deletes every bundle of its session, covered or not.
    /// Caught by `bundle-deleted-uncovered`.
    GcUncovered,
    /// A restore takes the newest epoch that opens at the first position
    /// for the whole chain, and drops the paged epochs that continue it.
    /// Caught by `lost-write`.
    NewestBase,
    /// Epoch GC plans as if the chain's newest epoch were its base, as it
    /// could when no epoch continued a chain, and deletes what a paged
    /// epoch continues. Caught by `unrestorable`.
    GcChainHead,
    /// A donor claims the drain token over another's live claim. Caught by
    /// `donors-overlap`.
    IgnoreDrainToken,
    /// The readiness gate reads another node's released claim as live.
    /// Caught by `ready-stuck`.
    GateReadsReleasedClaim,
    /// The readiness gate looks at the claim alone and not at the lease of its
    /// holder, so a donor that crashed holds new nodes back for the lifetime of
    /// the token. Caught by `ready-stuck`.
    GateForgetsTheLease,
    /// The readiness gate stops asking after one unsettled read. Caught by
    /// `ready-stuck`.
    GateStopsAsking,
    /// The shell drops the lease renewal timer the core arms while it holds
    /// no lease, so a process whose first lease write failed never asks
    /// again, and never halts. Caught by `zombie-process`.
    DropLeaseRetry,
    /// The shell stamps an alarm timer's firing a second late on the wall
    /// clock, so the core takes an alarm a second early for due. Caught by
    /// `alarm-not-due`.
    AlarmClockAhead,
    /// The shell drops the core's release of a handler's call to a third
    /// party, so the call waits forever. Caught by `unresolved`.
    LostFetchRelease,
    /// An alarm handler that does not re-arm commits without consuming its
    /// alarm, so the alarm fires again and its call goes out twice. Caught
    /// by `alarm-call-repeated`.
    KeepConsumedAlarm,
    /// A restore links the newest epoch that ends at a paged epoch's cut,
    /// and not only the one its marker names, as celld did before 8f3aca8.
    /// Caught by `torn-restore`.
    LinkByCut,
    /// The eviction snapshot of an epoch in which nobody wrote names that epoch as the
    /// end of its chain, and it has no object. The next one goes on from nothing. Caught
    /// by `unrestorable`.
    CopyNamesItsEpoch,
    /// The replicator does not see the first writes of an epoch, and takes it for one in
    /// which nobody wrote. The followers confirm them, and the stop lets the cell go
    /// without them. Caught by `lost-write`.
    WriteTakenForNone,
    /// The shell does not end the handler of a firing that the core gave up
    /// (`Effect::AbortAlarm`). Caught by `alarm-copies`.
    LostAlarmAbort,
    /// A cleanup whose final capture cannot read its database tries again
    /// for ever instead of reporting `RuntimeStopFailed`. Caught by
    /// `liveness`.
    CleanupRetriesUnreadable,
    /// The bucket answers the release of an ownership record, but does not
    /// write it. Caught by `release-not-written`.
    LostRelease,
    /// A follower stops, and a new pod is ready, while the log of a dead pod
    /// still needs the follower, as celld did before c66c772. Caught by
    /// `rollout-loss`.
    LeaveLastCopy,
    /// A follower stops without the record of a leader that lives, which dies next, as
    /// celld did before it told its leaders that it leaves. Caught by `rollout-loss`.
    LeaveLiveLeader,
    /// The shell does not say which log state a lease write carried, so the
    /// core does not know its own record when the write lands late. Caught by
    /// `fenced-by-itself`.
    ForgetLogStamp,
    /// The bundle loop goes on while a stop seals the log, so a write that a
    /// bundle proves lies under the seal, where no recovery reads it. Caught by
    /// `sealed-over-bundle`.
    FlushWhileClosing,
    /// The shell does not tell the core of a request that comes while the core
    /// evicts its cell. Caught by `evicted-while-waiting` and `request-lost`.
    RequestLostInEviction,
    /// The bucket keeps every wake entry that it is told to delete, so each scan
    /// wakes a cell without an alarm. Caught by `wake-loop`.
    KeepWakeEntries,
    /// The timers and the wake hints of a cell that sleeps here do not reach the
    /// core. Caught by `alarm-late`.
    SleepingAlarmLost,
    /// The same, but only for a cell whose record an operator released, until the cell
    /// starts again. Caught by `alarm-late`.
    ReleasedAlarmLost,
    /// The shell forgets that the wake entry of an alarm has landed. Caught by
    /// `alarm-without-entry`.
    EntryUnconfirmed,
    /// The shell stamps its load samples half an idle time ahead. Caught by
    /// `slept-early`.
    IdleClockAhead,
    /// The core hears that the hibernatable sockets of a cell closed when the cell
    /// leaves memory. Caught by `socket-forgotten`.
    SleepClosesSockets,
    /// A stop gives the core the end of the time for its handlers on another clock,
    /// so that it is over at once, as this simulator did until now. Caught by
    /// `cut-in-window`.
    DrainWindowOver,
    /// The shell does not say that work goes on after an answer. Caught by
    /// `work-cut-by-sleep`.
    BackgroundUnreported,
    /// The host lets the code of an instance that is gone call a third party. Its call
    /// names its epoch, which can be that of the next instance. Caught by `dead-call`.
    DeadCodeCalls,
    /// The same, and the call does not name its epoch. Caught by `dead-call`.
    DeadCallWithoutEpoch,
    /// The actor loses what came while it was busy. Caught by `request-lost`.
    MailboxLost,
    /// A stop whose pause has grown to a second never tries again. Caught
    /// by `request-lost`.
    StopGivesUp,
    /// The stop of an eviction waits for a long turn of its isolate, however long. Caught by
    /// `evictions-held-by-a-turn`.
    StopWaitsForTurn,
    /// The core does not hear that a clean stop has given up, and its place for evictions
    /// stays taken. Caught by `idle-not-evicted`.
    PlaceNotReturned,
    /// After a clean stop has failed, nobody looks for idle cells again. Caught by
    /// `idle-not-evicted`.
    IdleForgotten,
    /// A leader without a follower counts what it uploads by itself as brought to the bucket
    /// before the bucket has answered. Caught by `ack-before-durable`.
    UploadCountsEarly,
    /// A round of the log packs large writes too, and the small ones of all other cells wait
    /// for them, also for the next bundle, as in celld up to ds.6. Caught by `refused-beside-a-packing`.
    RoundWaitsForTheLargest,
    /// The round that sends a write which was packed beside it credits what the cell wrote
    /// since. Caught by `fleet-proof-unbacked`.
    LaterWritesCredited,
    /// The leader tells its followers to drop the rows of a bundle that is still on its way
    /// to the bucket. Caught by `dropped-before-the-bucket`.
    CoveredBeforeTheBundle,
    /// The leader tells its followers to drop the rows of a cell that the bundle passed over.
    /// Caught by `dropped-before-the-bucket`.
    CoveredWithPassedOver,
    /// A round counts a large write, which it gives to the bucket alone, as sent to the
    /// followers. Caught by `fleet-proof-unbacked`.
    DirectCountsAsShipped,
    /// A bundle waits for a cell that is packed beside the round, and brings no row of the
    /// others meanwhile. Caught by `only-on-the-nodes`.
    BundleWaitsForThePacking,
    /// A bundle has begun with a cell before it showed that its packing takes long, and brings
    /// no row of the others until that is over. Caught by `only-on-the-nodes`.
    BundleKeepsASlowCell,
    /// A bundle passed over a cell that was packed, and counts its rows as brought to the
    /// bucket. Caught by `bundle-credit-unheld`.
    PassedOverCounts,
    /// An upload that failed and begins again counts the parts that the bucket had
    /// already as progress, so the write behind it never gives up. Caught by
    /// `proof-without-progress`.
    RepeatedPartMoves,
    /// The capture of a later write gives an earlier one of the same cell a new budget,
    /// so a cell that goes on writing to a bucket that takes nothing never gives up.
    /// Caught by `proof-without-progress`.
    LaterWriteMoves,
    /// A node that stays opens its door and does not tell its core, which gives the
    /// cells away all the same. Caught by `evicted-while-waiting`.
    StayUntold,
    /// A node that stays goes on holding its alarms, so neither a timer nor a wake scan
    /// starts one. Caught by `alarm-not-fired`.
    StayForgetsAlarms,
    /// A node that stays gives no answer to the requests that waited for a cell to move.
    /// Caught by `request-lost`.
    StayForgetsParked,
    /// A node goes back although it has begun to close its log. No follower
    /// acknowledges a write for it any more, until it starts again. Caught by
    /// `reopen-stuck`.
    StayAfterClose,
    /// A node that leaves takes the mark from its record first, and brings its rows to
    /// the bucket after that. Caught by `lost-write`.
    LeaveUnmarksEarly,
    /// A node that has left and stays does not open its log again. Caught by
    /// `reopen-stuck`.
    LeftForGood,
}

impl Mutation {
    pub const ALL: [Mutation; 83] = [
        Mutation::IgnoreCasGuard,
        Mutation::PhantomClaim,
        Mutation::SkipPublish,
        Mutation::AckBeforeUpload,
        Mutation::StaleRestore,
        Mutation::ReadsBypassGate,
        Mutation::BlindVerify,
        Mutation::RejectClaims,
        Mutation::TornRestore,
        Mutation::StaleEpoch,
        Mutation::SlowMonoClock,
        Mutation::StaleRegistry,
        Mutation::PhantomSocketClose,
        Mutation::LostWakeEntry,
        Mutation::AlarmsUnreported,
        Mutation::SkipLogRecovery,
        Mutation::FollowerIgnoresSeal,
        Mutation::ErrorsBypassGate,
        Mutation::FollowerCorrupts,
        Mutation::AcceptUnclaimed,
        Mutation::RetireUnproven,
        Mutation::StaleSnapshot,
        Mutation::GcUnlisted,
        Mutation::CollectUnretired,
        Mutation::CreditAfterSeal,
        Mutation::ReopenUntiered,
        Mutation::UnmarkUntiered,
        Mutation::LossWithoutWaiting,
        Mutation::CreditBeforeActivation,
        Mutation::GcUncovered,
        Mutation::NewestBase,
        Mutation::GcChainHead,
        Mutation::IgnoreDrainToken,
        Mutation::GateReadsReleasedClaim,
        Mutation::GateForgetsTheLease,
        Mutation::GateStopsAsking,
        Mutation::DropLeaseRetry,
        Mutation::AlarmClockAhead,
        Mutation::LostFetchRelease,
        Mutation::KeepConsumedAlarm,
        Mutation::LinkByCut,
        Mutation::CopyNamesItsEpoch,
        Mutation::WriteTakenForNone,
        Mutation::LostAlarmAbort,
        Mutation::CleanupRetriesUnreadable,
        Mutation::LostRelease,
        Mutation::LeaveLastCopy,
        Mutation::LeaveLiveLeader,
        Mutation::ForgetLogStamp,
        Mutation::FlushWhileClosing,
        Mutation::RequestLostInEviction,
        Mutation::KeepWakeEntries,
        Mutation::SleepingAlarmLost,
        Mutation::ReleasedAlarmLost,
        Mutation::EntryUnconfirmed,
        Mutation::IdleClockAhead,
        Mutation::SleepClosesSockets,
        Mutation::DrainWindowOver,
        Mutation::BackgroundUnreported,
        Mutation::DeadCodeCalls,
        Mutation::DeadCallWithoutEpoch,
        Mutation::MailboxLost,
        Mutation::StopGivesUp,
        Mutation::StopWaitsForTurn,
        Mutation::PlaceNotReturned,
        Mutation::IdleForgotten,
        Mutation::UploadCountsEarly,
        Mutation::RoundWaitsForTheLargest,
        Mutation::LaterWritesCredited,
        Mutation::CoveredBeforeTheBundle,
        Mutation::CoveredWithPassedOver,
        Mutation::DirectCountsAsShipped,
        Mutation::BundleWaitsForThePacking,
        Mutation::BundleKeepsASlowCell,
        Mutation::PassedOverCounts,
        Mutation::RepeatedPartMoves,
        Mutation::LaterWriteMoves,
        Mutation::StayUntold,
        Mutation::StayForgetsAlarms,
        Mutation::StayForgetsParked,
        Mutation::StayAfterClose,
        Mutation::LeaveUnmarksEarly,
        Mutation::LeftForGood,
    ];
}

/// What happens to a node besides its requests and its faults, and how
/// often. Rates are per simulated minute across the whole fleet; zero turns
/// one off.
#[derive(Clone, Debug, Default)]
pub struct Operator {
    /// An operator asks a node to evict a cell (`POST /evict/<cell>`).
    pub evictions: f64,
    /// The node's log tier asks its core to renew the lease now
    /// (`Message::NudgeNodeLease`).
    pub nudges: f64,
    /// An operator shuts a node down gracefully: it hands every cell to a
    /// peer, exits, and is restarted.
    pub drains: f64,
    /// Share of those shutdowns that the operator takes back while they are under
    /// way, some of them too late (`Event::Stay`).
    pub stays: f64,
    /// An operator replaces a node's process in place: the replacement
    /// resumes its databases where they are.
    pub preserves: f64,
    /// The balancer asks a node to give a few idle cells to emptier peers.
    pub rebalances: f64,
    /// A node adopts a new application generation, and moves its resident
    /// cells onto it.
    pub deploys: f64,
    /// Share of the operator's evictions that also release the ownership
    /// record (`POST /evict/<cell>?release`).
    pub release: f64,
    /// The operator evicts only cells that are in memory, and asks the node that has
    /// the cell.
    pub finds_the_cell: bool,
    /// A rolling update replaces a pod by one with a new name and an empty
    /// disk, one at a time (`world/replace.rs`).
    pub replacements: f64,
    /// The new pod is ready before the old one stops.
    pub surge: bool,
    /// Share of the old pods that die at once instead of draining.
    pub killed: f64,
    /// Share of the other ones that a control plane first asks to leave (`POST /leave`).
    /// After the "yes" it kills the pod with its disk, or stops it, or forgets it
    /// (`world/leave.rs`).
    pub asked: f64,
    /// How long a new pod takes to start.
    pub pod_start_ms: (u64, u64),
    /// A pod is ready only once its readiness gate has opened
    /// (`world/drain.rs`): no client and no rollout sees it before.
    pub gated: bool,
}

/// What goes wrong, and how often. Rates are per simulated minute across
/// the whole fleet; zero turns a fault off.
#[derive(Clone, Debug, Default)]
pub struct Faults {
    pub crashes: f64,
    /// Chance that a crash also loses the node's disk.
    pub wipe_probability: f64,
    /// A process stops running for a while, then carries on.
    pub pauses: f64,
    /// Longest pause. Longer than a TTL lets a peer take cells over while
    /// the paused owner still believes it holds them.
    pub max_pause_ms: u64,
    /// Chance that a pause is a VM suspend, during which the process's
    /// monotonic clock stops too.
    pub suspend_probability: f64,
    /// A node loses the network: the bucket and its peers.
    pub partitions: f64,
    pub max_partition_ms: u64,
    /// A process's wall clock jumps, either way, by up to the maximum.
    pub clock_steps: f64,
    pub max_clock_step_ms: u64,
    /// Each node's wall clock is off by a fixed amount, up to this either
    /// way.
    pub max_skew_ms: u64,
    /// Chance per bucket call: it fails and did not apply; its request was
    /// lost; or it applied and its response was lost.
    pub store_definite: f64,
    pub store_lost_request: f64,
    pub store_lost_response: f64,
    /// Chance per hop of a latency spike of up to `store_spike_ms`.
    pub store_spike_probability: f64,
    pub store_spike_ms: u64,
    /// A machine's follower disk turns slow for a while, up to
    /// `max_gray_ms`: each append it writes, and each probe it answers,
    /// takes up to `gray_latency_ms` longer, as behind a dying disk's
    /// fsync, in the order the disk took them. An append is not on the disk,
    /// and not confirmed, until then.
    pub gray_followers: f64,
    pub max_gray_ms: u64,
    pub gray_latency_ms: u64,
    /// Per simulated minute, as every rate here: a process's memory grows
    /// by up to `max_surge_mb` for a few seconds, held by no cell (a large
    /// request body, an allocator spike), so shedding cells cannot give it
    /// back. Only with `SimConfig::memory`.
    pub surges: f64,
    pub max_surge_mb: u64,
    /// Chance that a runtime restarted on a new application generation,
    /// the second half of a swap, fails to start: the new code does not
    /// load. Only in the chaos window.
    pub start_failures: f64,
    /// Chance that any other runtime start fails, after a restore or a
    /// clean reload: the code does not load, or the database does not
    /// open. Production's `start_cell` then returns with the restored
    /// database still open, and so does the shell. Only in the chaos window.
    pub cold_start_failures: f64,
    /// Chance that a runtime start is slow: it succeeds or fails only after
    /// up to `max_slow_start_ms` more, as code that takes long to load.
    /// Past the core's operation deadline the start has timed out and still
    /// runs: the shell cannot cancel it. Only in the chaos window.
    pub slow_starts: f64,
    pub max_slow_start_ms: u64,
    /// Chance that a step of an activation is slow: the read of the owner, the
    /// restore, or the start of the runtime takes up to `max_slow_wake_ms` more, as
    /// with a long chain, a fold in front of it, a slow store or much code. Unlike
    /// the other faults it lasts for the whole workload, so that a cell can still
    /// need longer than its idle time to wake in a quiet fleet.
    pub slow_wakes: f64,
    pub max_slow_wake_ms: u64,
    /// Chance that publishing a started runtime fails, and publishes
    /// nothing. Production's publish fails when its registry holds no
    /// started runtime of that epoch (`publish_cell`); nothing simulated
    /// empties the registry, so the shell fails the publish outright. Only
    /// in the chaos window.
    pub publish_failures: f64,
    /// Chance that a restore which reuses a database left on this node's
    /// disk (an eviction snapshot, or a clean reload's resumed file) fails:
    /// production's `restore_cell` renames and opens that file, and either
    /// can fail. The file stays where it was. Only in the chaos window.
    pub reuse_failures: f64,
    /// Chance that the final capture of a cleanup cannot read its database:
    /// the device failed it, and every retry fails too. Only in the chaos
    /// window.
    pub unreadable_cleanups: f64,
}

impl SimConfig {
    pub fn calm() -> Self {
        Self {
            nodes: 3,
            cells: 6,
            ttl_ms: 3_000,
            duration_ms: 30_000,
            chaos_ms: 0,
            faults: Faults::default(),
            store_latency_ms: (2, 20),
            request_gap_ms: (5, 60),
            write_probability: 0.6,
            cancel_probability: 0.0,
            websocket_probability: 0.02,
            socket_life_ms: (200, 5_000),
            message_gap_ms: (20, 500),
            effect_probability: 0.1,
            error_probability: 0.0,
            worker_probability: 0.1,
            alarm_probability: 0.05,
            operator: Operator {
                evictions: 30.0,
                nudges: 6.0,
                // A drain fails the requests it cuts off; the calm fleet
                // answers every one.
                drains: 0.0,
                preserves: 0.0,
                rebalances: 6.0,
                // A forced swap cancels the requests it cuts off.
                deploys: 0.0,
                ..Operator::default()
            },
            max_resident: 4,
            max_activations: 4,
            sticky_eviction: false,
            idle_evict_ms: None,
            alarm_resident_ms: 1_000,
            alarm_ahead_ms: (50, 3_000),
            long_tasks: 0.0,
            max_task_ms: 0,
            pending_hold_ms: 900_000,
            long_handlers: 0.0,
            max_handler_ms: 0,
            long_turns: 0.0,
            max_turn_ms: 0,
            slow_containers: 0.0,
            max_container_ms: 0,
            failing_stops: 0.0,
            stalls: 0.0,
            max_stall_ms: 0,
            log_recovery_attempts: 240,
            background_alarms: 0.0,
            long_alarms: 0.0,
            lossless: false,
            fleet: false,
            cells_per_heap: 32,
            heaps_apart: 0,
            memory: None,
            epoch_gc_grace_ms: None,
            paged: 0.0,
            large_uploads: 0.0,
            packings: 0.0,
            mutation: None,
            trace: false,
        }
    }

    /// Processes crash `per_minute` times a minute for the first 20 s, a
    /// third of them losing their disk. The run then goes on undisturbed
    /// long enough for every restart and takeover to finish.
    pub fn crashing(per_minute: f64) -> Self {
        Self {
            duration_ms: 45_000,
            chaos_ms: 20_000,
            faults: Faults {
                crashes: per_minute,
                wipe_probability: 0.3,
                ..Faults::default()
            },
            ..Self::calm()
        }
    }

    /// Every fault at once for the first 20 s.
    pub fn chaos() -> Self {
        let ttl_ms = Self::calm().ttl_ms;
        Self {
            faults: Faults {
                crashes: 3.0,
                wipe_probability: 0.3,
                pauses: 4.0,
                max_pause_ms: 2 * ttl_ms,
                suspend_probability: 0.3,
                partitions: 3.0,
                max_partition_ms: 2 * ttl_ms,
                clock_steps: 2.0,
                max_clock_step_ms: 1_000,
                max_skew_ms: 300,
                store_definite: 0.01,
                store_lost_request: 0.01,
                store_lost_response: 0.01,
                store_spike_probability: 0.02,
                store_spike_ms: 3_000,
                ..Faults::default()
            },
            cancel_probability: 0.05,
            error_probability: 0.05,
            // Rare: a reset of a cell holding a socket trips a known core
            // invariant, and ends the run.
            websocket_probability: 0.002,
            operator: Operator {
                drains: 2.0,
                preserves: 2.0,
                deploys: 2.0,
                ..Self::calm().operator
            },
            ..Self::crashing(3.0)
        }
    }

    /// Production: a pair of pods in the fleet posture without a disk that
    /// outlives them, replaced one at a time and as fast as they become
    /// ready. Every old pod drains and nothing else goes wrong, so nothing at
    /// all may be lost. `--killed` makes some of them die at once, and then
    /// the next replacement can be a second failure.
    pub fn rollout(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0x524f_4c4c_0000_0000);
        let r = &mut rng;
        Self {
            nodes: r.range(2, 3) as usize,
            cells: r.range(3, 8) as usize,
            ttl_ms: *r.pick(&[3_000, 10_000]).unwrap(),
            duration_ms: 90_000,
            store_latency_ms: (1, *r.pick(&[10, 40, 120]).unwrap()),
            max_resident: 8,
            fleet: true,
            lossless: true,
            sticky_eviction: r.chance(0.5),
            idle_evict_ms: r.chance(0.5).then(|| r.range(500, 5_000)),
            epoch_gc_grace_ms: r.chance(0.5).then_some(2_000),
            paged: *r.pick(&[0.0, 1.0]).unwrap(),
            websocket_probability: 0.0,
            operator: Operator {
                evictions: 0.0,
                nudges: 0.0,
                rebalances: *r.pick(&[0.0, 6.0]).unwrap(),
                replacements: 30.0,
                surge: r.chance(0.5),
                pod_start_ms: *r.pick(&[(500, 3_000), (10_000, 20_000)]).unwrap(),
                gated: true,
                ..Operator::default()
            },
            ..Self::calm()
        }
    }

    /// Objects that sleep after 1 to 10 seconds, with traffic that lets them: each
    /// cell gets a request every few seconds, and its alarms are both nearer and
    /// farther than the idle time and than the window that keeps a cell for a near
    /// alarm. Waking can take longer than the idle time. Half the faults of the swarm
    /// are on for the first half of the run; then the fleet is quiet for long enough
    /// to see what was forgotten.
    pub fn short_sleep(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0x534c_4545_5000_0000);
        let r = &mut rng;
        let ttl_ms = *r.pick(&[3_000, 10_000]).unwrap();
        let mut faults = match r.chance(0.7) {
            true => Faults::draw(r, ttl_ms),
            false => Faults::default(),
        };
        // Clocks that are wrong excuse a stale read. The swarm has them.
        (faults.max_skew_ms, faults.clock_steps) = (0, 0.0);
        faults.suspend_probability = 0.0;
        if r.chance(0.7) {
            faults.slow_wakes = *r.pick(&[0.2, 1.0]).unwrap();
            faults.max_slow_wake_ms = *r.pick(&[1_500, 4_000, 12_000]).unwrap();
        }
        let cells = r.range(3, 10) as usize;
        let gap = *r.pick(&[1_000, 4_000, 12_000]).unwrap() / cells as u64;
        let fleet = r.chance(0.5);
        // A place for each cell, or a queue for the places. A socket that pins its cell
        // for a minute then keeps the others out, and that is no defect.
        let max_resident = *r.pick(&[2, 4, 16, 16]).unwrap();
        let socket_life_ms = match max_resident >= cells {
            true => (1_000, 60_000),
            false => (200, 5_000),
        };
        Self {
            nodes: r.range(2, 4) as usize,
            cells,
            ttl_ms,
            duration_ms: 150_000,
            chaos_ms: 40_000,
            faults,
            store_latency_ms: (1, *r.pick(&[10, 40, 120]).unwrap()),
            request_gap_ms: (2, 2 * gap),
            write_probability: *r.pick(&[0.2, 0.6]).unwrap(),
            websocket_probability: *r.pick(&[0.0, 0.1, 0.3]).unwrap(),
            alarm_probability: *r.pick(&[0.0, 0.1, 0.4]).unwrap(),
            alarm_ahead_ms: *r.pick(&[(50, 3_000), (1_000, 30_000)]).unwrap(),
            alarm_resident_ms: *r.pick(&[1, 1_000, 10_000, 3_600_000]).unwrap(),
            idle_evict_ms: Some(*r.pick(&[1_000, 2_000, 5_000, 10_000]).unwrap()),
            // Sockets that are silent for longer than the idle time.
            socket_life_ms,
            message_gap_ms: *r.pick(&[(20, 500), (1_000, 30_000)]).unwrap(),
            long_tasks: *r.pick(&[0.0, 0.1, 0.3]).unwrap(),
            max_task_ms: *r.pick(&[3_000, 15_000]).unwrap(),
            pending_hold_ms: *r.pick(&[900_000, 4_000]).unwrap(),
            long_handlers: *r.pick(&[0.0, 0.1]).unwrap(),
            max_handler_ms: 8_000,
            // A turn longer than the operation deadline is rare.
            long_turns: *r.pick(&[0.0, 0.0, 0.03]).unwrap(),
            max_turn_ms: *r.pick(&[2_000, 20_000]).unwrap(),
            slow_containers: *r.pick(&[0.0, 0.2]).unwrap(),
            max_container_ms: 5_000,
            failing_stops: *r.pick(&[0.0, 0.0, 0.7]).unwrap(),
            stalls: *r.pick(&[0.0, 10.0]).unwrap(),
            max_stall_ms: 2_000,
            background_alarms: *r.pick(&[0.0, 0.05]).unwrap(),
            max_resident,
            max_activations: *r.pick(&[1, 4]).unwrap(),
            sticky_eviction: r.chance(0.5),
            fleet,
            paged: *r.pick(&[0.0, 0.5]).unwrap(),
            epoch_gc_grace_ms: r.chance(0.5).then_some(2_000),
            operator: Operator {
                evictions: 0.0,
                nudges: 0.0,
                drains: *r.pick(&[0.0, 2.0]).unwrap(),
                rebalances: *r.pick(&[0.0, 6.0]).unwrap(),
                deploys: *r.pick(&[0.0, 1.0]).unwrap(),
                ..Operator::default()
            },
            ..Self::calm()
        }
    }

    /// An operator takes the record of a cell back, `per_minute` times across the fleet,
    /// from the node that has the cell in memory. Nodes keep their cells for near alarms.
    /// In half the seeds a cell gets a request about once a minute: more would start a
    /// released cell before anyone could see that its alarm is lost.
    pub fn releases(mut self, seed: u64, per_minute: f64) -> Self {
        let mut r = Rng::new(seed ^ 0x4e45_4152_0000_0000);
        self.operator.evictions = per_minute;
        self.operator.release = 1.0;
        self.operator.finds_the_cell = true;
        self.alarm_resident_ms = *r.pick(&[10_000, 3_600_000]).unwrap();
        self.alarm_probability = *r.pick(&[0.4, 0.8]).unwrap();
        if r.chance(0.5) {
            self.request_gap_ms = (2, 120_000 / self.cells as u64);
        }
        self
    }

    /// A store that needs seconds for a request now and then, for the whole run.
    pub fn slow_store(mut self) -> Self {
        self.faults.store_spike_probability = 0.05;
        self.faults.store_spike_ms = 6_000;
        self.chaos_ms = self.duration_ms;
        self
    }

    /// One configuration drawn from the seed (swarm testing). Each seed
    /// turns on a different subset of faults at different strengths, and
    /// sizes the fleet and the core differently, so a sweep reaches
    /// combinations that one fixed mix would rarely produce: a run with
    /// only partitions finds what a run full of crashes hides.
    ///
    /// The draw uses its own stream, so the run itself replays exactly as
    /// it would with the same config passed by hand.
    pub fn swarm(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0x5357_4152_4d00_0000);
        let r = &mut rng;
        let ttl_ms = *r.pick(&[2_000, 3_000, 5_000, 10_000]).unwrap();
        let mut faults = Faults::draw(r, ttl_ms);
        // Each of these is drawn from a stream of its own (`drawn`), so that
        // every other draw of a seed stays what it was before it was added.
        // Slow followers:
        if let Some(mut gray) = drawn(seed, 0x4752_4159_0000_0000) {
            faults.gray_followers = gray.range(1, 6) as f64;
            faults.max_gray_ms = gray.range(2_000, 15_000);
            faults.gray_latency_ms = gray.range(30, 3_000);
        }
        // Memory surges.
        if let Some(mut surging) = drawn(seed, 0x5355_5247_0000_0000) {
            faults.surges = *surging.pick(&[3.0, 10.0]).unwrap();
            faults.max_surge_mb = *surging.pick(&[100, 400]).unwrap();
        }
        // Failed swap restarts.
        if let Some(mut starting) = drawn(seed, 0x5354_4152_5400_0000) {
            faults.start_failures = *starting.pick(&[0.1, 0.5]).unwrap();
        }
        // Failed starts of any other kind.
        if let Some(mut cold) = drawn(seed, 0x434f_4c44_5354_0000) {
            faults.cold_start_failures = *cold.pick(&[0.05, 0.2]).unwrap();
        }
        // Slow starts.
        if let Some(mut slow) = drawn(seed, 0x534c_4f57_0000_0000) {
            faults.slow_starts = *slow.pick(&[0.02, 0.1]).unwrap();
            faults.max_slow_start_ms = *slow.pick(&[20_000, 30_000]).unwrap();
        }
        // Failed publishes.
        if let Some(mut publishing) = drawn(seed, 0x5055_424c_0000_0000) {
            faults.publish_failures = *publishing.pick(&[0.02, 0.1]).unwrap();
        }
        // Failed reuses of a local database.
        if let Some(mut reusing) = drawn(seed, 0x5245_5553_4500_0000) {
            faults.reuse_failures = *reusing.pick(&[0.1, 0.5]).unwrap();
        }
        // A low log recovery limit: an operator's setting.
        let log_recovery_attempts = drawn(seed, 0x5245_434f_5600_0000)
            .map_or(240, |mut recovering| *recovering.pick(&[1, 3]).unwrap());
        // Background alarm writes.
        let background_alarms = drawn(seed, 0x4241_434b_0000_0000).map_or(0.0, |mut background| {
            *background.pick(&[0.05, 0.2]).unwrap()
        });
        // Alarm handlers that outlive the operation deadline.
        let long_alarms = drawn(seed, 0x4c4f_4e47_0000_0000)
            .map_or(0.0, |mut long| *long.pick(&[0.05, 0.3]).unwrap());
        // Databases that a cleanup cannot read.
        if let Some(mut failing) = drawn(seed, 0x4549_4f00_0000_0000) {
            faults.unreadable_cleanups = *failing.pick(&[0.1, 0.5]).unwrap();
        }
        // Paging.
        let paged = drawn(seed, 0x5041_4745_0000_0000)
            .map_or(0.0, |mut paging| *paging.pick(&[0.3, 1.0]).unwrap());
        Self {
            nodes: r.range(2, 5) as usize,
            cells: r.range(2, 10) as usize,
            ttl_ms,
            faults,
            store_latency_ms: (1, *r.pick(&[10, 40, 120]).unwrap()),
            request_gap_ms: (2, r.range(20, 120)),
            max_resident: r.range(2, 8) as usize,
            max_activations: r.range(1, 4) as usize,
            sticky_eviction: r.chance(0.5),
            idle_evict_ms: r.chance(0.3).then(|| r.range(500, 5_000)),
            log_recovery_attempts,
            background_alarms,
            long_alarms,
            // Drawn last, so the draws above keep the shapes they had.
            cancel_probability: *r.pick(&[0.0, 0.02, 0.1]).unwrap(),
            // A quarter of the seeds: see `chaos`.
            websocket_probability: *r.pick(&[0.0, 0.0, 0.0, 0.005]).unwrap(),
            effect_probability: *r.pick(&[0.0, 0.1, 0.5]).unwrap(),
            worker_probability: *r.pick(&[0.0, 0.1, 0.3]).unwrap(),
            alarm_probability: *r.pick(&[0.0, 0.05, 0.2]).unwrap(),
            operator: Operator::draw(r).with_pods(seed),
            fleet: r.chance(0.5),
            memory: r.chance(0.5).then(|| Memory::with_room(r.range(1, 4))),
            error_probability: *r.pick(&[0.0, 0.05, 0.2]).unwrap(),
            epoch_gc_grace_ms: r.chance(0.5).then(|| *r.pick(&[0, 2_000, 10_000]).unwrap()),
            cells_per_heap: *r.pick(&[1, 2, 3, 32]).unwrap(),
            heaps_apart: *r.pick(&[0, 0, 2]).unwrap(),
            paged,
            // The same 20 s of faults and 25 s of calm as `crashing`.
            ..Self::crashing(0.0)
        }
    }
}

/// A draw of `SimConfig::swarm` added after the rest: from a stream of its
/// own, keyed by `salt`, so adding it moves no other draw of a seed. Half
/// the seeds turn it on, and draw its settings from the stream returned.
fn drawn(seed: u64, salt: u64) -> Option<Rng> {
    let mut rng = Rng::new(seed ^ salt);
    rng.chance(0.5).then_some(rng)
}

impl Faults {
    /// A fault mix for one swarm seed: each fault on in about half the
    /// seeds, at a drawn strength. Pauses and partitions last up to three
    /// lease lifetimes, long enough for a peer to take cells over.
    fn draw(r: &mut Rng, ttl_ms: u64) -> Self {
        let maybe = |r: &mut Rng, lo: u64, hi: u64| {
            let rate = r.range(lo, hi) as f64;
            if r.chance(0.5) {
                rate
            } else {
                0.0
            }
        };
        let either = |r: &mut Rng, p: f64| if r.chance(0.5) { p } else { 0.0 };
        Self {
            crashes: maybe(r, 1, 6),
            wipe_probability: either(r, 0.3),
            pauses: maybe(r, 1, 8),
            max_pause_ms: ttl_ms * r.range(1, 3),
            suspend_probability: either(r, 0.5),
            partitions: maybe(r, 1, 6),
            max_partition_ms: ttl_ms * r.range(1, 3),
            clock_steps: maybe(r, 1, 4),
            max_clock_step_ms: r.range(100, 3_000),
            max_skew_ms: *r.pick(&[0, 50, 300]).unwrap(),
            store_definite: either(r, 0.02),
            store_lost_request: either(r, 0.02),
            store_lost_response: either(r, 0.03),
            store_spike_probability: either(r, 0.02),
            store_spike_ms: r.range(500, 4_000),
            gray_followers: 0.0,
            max_gray_ms: 0,
            gray_latency_ms: 0,
            surges: 0.0,
            max_surge_mb: 0,
            start_failures: 0.0,
            cold_start_failures: 0.0,
            slow_starts: 0.0,
            max_slow_start_ms: 0,
            slow_wakes: 0.0,
            max_slow_wake_ms: 0,
            publish_failures: 0.0,
            reuse_failures: 0.0,
            unreadable_cleanups: 0.0,
        }
    }
}

impl Operator {
    /// What was added to the swarm's operator later: evictions that release
    /// the record, and pods that are replaced.
    fn with_pods(mut self, seed: u64) -> Self {
        if let Some(mut releasing) = drawn(seed, 0x5245_4c45_4153_0000) {
            self.release = *releasing.pick(&[0.3, 1.0]).unwrap();
        }
        if let Some(mut pods) = drawn(seed, 0x504f_4453_0000_0000) {
            self.replacements = *pods.pick(&[6.0, 20.0]).unwrap();
            self.surge = pods.chance(0.5);
            self.killed = *pods.pick(&[0.0, 0.3]).unwrap();
            self.pod_start_ms = *pods.pick(&[(500, 3_000), (5_000, 10_000)]).unwrap();
        }
        if let Some(mut asking) = drawn(seed, 0x4c45_4156_4500_0000) {
            self.asked = *asking.pick(&[0.5, 1.0]).unwrap();
        }
        if let Some(mut staying) = drawn(seed, 0x5354_4159_0000_0000) {
            self.stays = *staying.pick(&[0.5, 1.0]).unwrap();
        }
        self
    }

    /// An operator for one swarm seed: each act on in about half the
    /// seeds, at a drawn rate.
    fn draw(r: &mut Rng) -> Self {
        let mut maybe = |lo: u64, hi: u64| {
            let rate = r.range(lo, hi) as f64;
            if r.chance(0.5) {
                rate
            } else {
                0.0
            }
        };
        Self {
            evictions: maybe(1, 30),
            nudges: maybe(1, 30),
            drains: maybe(1, 4),
            rebalances: maybe(1, 30),
            preserves: maybe(1, 4),
            deploys: maybe(1, 6),
            // Drawn in `swarm`, from streams of their own.
            ..Self::default()
        }
    }
}

/// Counts of what a run did. A check that never had anything to look at
/// proves nothing, so the tests read these too.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub events: u64,
    pub requests: u64,
    /// Requests whose response was released to the client.
    pub answered: u64,
    /// Requests the core refused, or whose response it refused to release.
    pub failed: u64,
    /// Requests whose client gave up first.
    pub cancelled: u64,
    /// Writes a client was told succeeded.
    pub acked_writes: u64,
    /// Requests an ingress forwarded to another node.
    pub forwarded: u64,
    /// Forwards that came back without running: stale, full, unreachable.
    pub bounced: u64,
    pub crashes: u64,
    pub pauses: u64,
    pub partitions: u64,
    /// Bucket calls that failed, timed out or lost their answer.
    pub store_failures: u64,
    /// Lease renewals that landed after their attempt had ended.
    pub late_renewals: u64,
    /// Databases restored from the bucket: each one is checked for lost
    /// writes.
    pub restored: u64,
    /// Databases that went on with their chain from an eviction snapshot.
    pub went_on: u64,
    /// Of those, the ones that paged their cell.
    pub paged: u64,
    /// Parts of large uploads that the bucket refused, and proofs of a write that took
    /// longer than one budget because something moved.
    pub refused_parts: u64,
    /// Large writes that the log packed beside its rounds.
    /// Cell epochs of which a follower dropped rows that the bucket has.
    pub dropped_rows: u64,
    pub packed_beside: u64,
    /// And those that went to the bucket alone.
    pub went_direct: u64,
    /// Cells that a bundle passed over, because they were packed.
    pub passed_over: u64,
    pub long_proofs: u64,
    /// How often the probe went on past its end: large uploads still moved, or a process
    /// that slept past its lease was started again.
    pub longer_probes: u64,
    /// Epochs holding objects that restores' chain walks passed over,
    /// because a paged epoch's marker named an older source.
    pub passed_by_source: u64,
    /// Clean stop attempts that failed and tried again, and evictions a
    /// request took back before they published.
    pub stop_retries: u64,
    pub stops_abandoned: u64,
    /// Memory surges a process took.
    pub surges: u64,
    /// Drains that claimed the drain token, drains that gave up waiting
    /// for it, and processes whose readiness opened.
    pub drain_claims: u64,
    pub drain_bypasses: u64,
    pub ready: u64,
    /// Databases opened from an eviction snapshot instead of the bucket.
    pub reused: u64,
    /// Evictions an operator asked for, and those that evicted.
    pub evictions: u64,
    pub evicted: u64,
    /// Graceful shutdowns, and cells a peer acquired from their donor.
    pub drains: u64,
    /// Those that were taken back in time, and the ones that came too late.
    pub stays: u64,
    pub late_stays: u64,
    /// Nodes that said that they can go, and those that opened again after it.
    pub left: u64,
    pub left_stays: u64,
    pub handed_off: u64,
    /// Pods replaced by one with a new name and an empty disk.
    pub replaced: u64,
    /// The longest time a pod held its lease and was not ready.
    pub longest_gate_ms: u64,
    /// The time without a ready pod, after the first one was ready.
    pub dark_ms: u64,
    /// Alarm handlers that outlived the operation deadline, and those that
    /// the core gave up and the shell ended.
    pub long_alarms: u64,
    pub alarms_aborted: u64,
    /// Evictions that released the ownership record.
    pub releases: u64,
    /// Those of a cell in memory whose next alarm was so near that an idle node would
    /// have kept it (`SimConfig::alarm_resident_ms`).
    pub near_releases: u64,
    /// Cleanups that could not read their database.
    pub unreadable_cleanups: u64,
    /// Planned replacements, and databases a replacement resumed in place.
    pub preserves: u64,
    pub resumed: u64,
    /// Alarm writes background tasks made.
    pub background_alarms: u64,
    /// WebSockets handlers opened.
    pub sockets: u64,
    /// New application generations nodes adopted.
    pub deploys: u64,
    /// Handlers' calls to third parties the gate let out.
    pub effects: u64,
    /// Worker requests, and those that ran in a resident cell's isolate.
    pub workers: u64,
    pub workers_resident: u64,
    /// Alarms handlers set, alarms that fired and were consumed, handler
    /// commits the gate proved, and the wake hints scans sent.
    pub alarms_set: u64,
    pub alarms_fired: u64,
    pub alarms_proven: u64,
    pub wake_hints: u64,
    /// Durability proofs the fleet gave, logs recovered after their leader
    /// died, and acknowledged writes lost to a declared bounded loss: every
    /// follower of a session gone with its disk.
    pub fleet_proofs: u64,
    pub log_recoveries: u64,
    pub fleet_losses: u64,
    /// Recoveries that waited behind another node's live claim, and claims
    /// taken over once their heartbeat went stale.
    pub recovery_waits: u64,
    pub recovery_takeovers: u64,
    /// Epoch prefixes epoch GC deleted.
    pub epochs_deleted: u64,
    /// Compaction rounds that folded bundle rows into a prefix, and
    /// bundles bundle GC deleted.
    pub compactions: u64,
    pub bundles_deleted: u64,
    /// Handlers' error answers that reached their clients.
    pub errors: u64,
    /// Load samples after which a node was shedding on memory pressure.
    pub shedding_samples: u64,
    /// Cells that slept and woke, with `SimConfig::idle_evict_ms`.
    pub sleep: SleepStats,
    /// Requests and alarms that left long work behind, and how often the host refused
    /// what such work wanted when its instance was gone.
    pub long_tasks: u64,
    pub dead_calls: u64,
    /// Handlers that were one long turn, stops that waited for one, events that waited
    /// in a mailbox, and the longest pause between two attempts of a stop.
    pub long_turns: u64,
    pub stops_behind_a_turn: u64,
    /// Evictions that the shell refused because of such a turn.
    pub stops_refused: u64,
    pub mailbox_waits: u64,
    pub longest_stop_pause_ms: u64,
}

/// What a run produced.
#[derive(Debug)]
pub struct Outcome {
    pub seed: u64,
    /// A hash of every event and effect, in order, with its time. Two runs
    /// of one seed must produce the same hash.
    pub trace_hash: u64,
    pub trace: Vec<String>,
    /// Processes that halted (self-fenced), as `node#incarnation`. A calm
    /// run has none.
    pub halts: Vec<String>,
    /// Nodes that held a live node lease when the run ended.
    pub authoritative: Vec<String>,
    /// A panic anywhere in the run, in a core or in the simulated shell,
    /// with its seed and time. A failed `State::validate` is one.
    pub panic: Option<String>,
    pub violations: Vec<Violation>,
    /// Hits on properties that are watched, not enforced: they never fail
    /// a run. See `checks.rs`.
    pub watched: Vec<Violation>,
    pub stats: Stats,
    /// The phase transitions the cores took (`coverage.rs`).
    pub coverage: coverage::Coverage,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.panic.is_none() && self.violations.is_empty()
    }
}

pub fn run(seed: u64, config: &SimConfig) -> Outcome {
    world::World::new(seed, config.clone()).run()
}
