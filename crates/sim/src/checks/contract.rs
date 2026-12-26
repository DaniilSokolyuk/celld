//! The contract a core keeps with any shell.
//!
//! The properties here judge one process's core alone, at every step it
//! takes: the event its shell sent it, the effects it returned, and the
//! bookkeeping the step left (`celld_logic::Ledger`, whose own properties
//! are in `ledger.rs`). Of the fleet they read only the claims the bucket
//! applied and which process restored each cell epoch. Every one is
//! watched.
//!
//! No `Mutation` plants a bug in a core, so the tests below feed each
//! property the broken step it is for.

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::{
    CasGuard, Effect, Epoch, Event, EvictionAdmission, Ledger, OpId, Phase, RequestId, Route,
    StopCause,
};

use super::{ledger, Checker, Hits};

impl Checker {
    /// The core of process `who` is about to take `event`. What the event
    /// itself proves, `core_answered` needs for the same step.
    pub fn core_asked(&mut self, who: &str, event: &Event) -> Asked {
        // Not `entry`, which would allocate a key at every event.
        if !self.cores.contains_key(who) {
            self.cores.insert(who.to_string(), Core::default());
        }
        self.cores.get_mut(who).expect("inserted").asked(event)
    }

    /// The core of process `who` took the event `core_asked` was told of,
    /// which reported `asked`: it returned `effects`, and now keeps
    /// `ledger`.
    pub fn core_answered(
        &mut self,
        t: u64,
        who: &str,
        asked: Asked,
        effects: &[Effect],
        ledger: &Ledger<'_>,
    ) {
        let core = self.cores.get_mut(who).expect("asked");
        let mut fleet = Fleet {
            claims: &self.claims,
            restorers: &mut self.restorers,
        };
        let mut hits = Hits {
            at_ms: t,
            watched: &mut self.watched,
            keys: &mut self.watched_keys,
        };
        for effect in effects {
            core.answered(who, &mut fleet, ledger, asked, effect, &mut hits);
        }
        if effects.iter().any(|e| matches!(e, Effect::Halt { .. })) {
            core.halted(who, &mut hits);
        }
        ledger::judge(who, ledger, &core.requests.offers, &mut hits);
    }
}

/// What the event a core takes proves, for the effects of the same step.
#[derive(Clone, Copy, Default)]
pub struct Asked {
    /// It is a durability proof, or an ownership read, of the output gate.
    proving: bool,
    /// It reports this eviction proof successful.
    proved: Option<OpId>,
}

/// One process's core as its shell has seen it: what it was asked and what
/// it answered, kept with the properties that read it.
#[derive(Default)]
pub(super) struct Core {
    requests: Requests,
    outputs: Outputs,
    runtimes: Runtimes,
    evictions: Evictions,
    ops: Ops,
}

impl Core {
    /// Record what `event` asks of the core, and what it reports.
    fn asked(&mut self, event: &Event) -> Asked {
        let mut asked = Asked::default();
        match event {
            Event::Request { request, cell }
            | Event::RequestAt { request, cell, .. }
            | Event::CapacityRequestAt { request, cell, .. }
            | Event::WebSocketRequestAt { request, cell, .. }
            | Event::GateRequestAt { request, cell, .. } => {
                self.requests.sent(*request, Some(cell));
            }
            Event::HandoffRequestAt { request, cell, .. } => {
                self.requests.sent(*request, Some(cell));
                self.requests.offers.insert(*request);
            }
            Event::WorkerRequest { request } => self.requests.sent(*request, None),
            Event::Cancel { request } => self.requests.cancelled(*request),
            Event::Output {
                request, channel, ..
            }
            | Event::OutputAt {
                request, channel, ..
            } => {
                self.outputs.held.insert((*request, channel.as_str()));
            }
            Event::DurableReached { .. } | Event::OwnershipVerified { .. } => {
                asked.proving = true;
            }
            Event::DurabilityChecked { op, result } => {
                asked.proved = result.is_ok().then_some(*op);
            }
            Event::RuntimeStarted { op, result, .. } => {
                self.runtimes.started(*op, result.is_ok());
            }
            Event::AlarmFinished { op, cell, .. } => self.runtimes.handler_ended(cell, *op),
            // Nothing these ask or report is part of the contract. Listed
            // by name, so a new event is classified here before it compiles.
            Event::StartNodeLease { .. }
            | Event::SelfNodeLeaseRead { .. }
            | Event::NodeLeaseCasCompleted { .. }
            | Event::LocalCellsRead { .. }
            | Event::TimerFired { .. }
            | Event::BeginPreserve
            | Event::ActivityFinished { .. }
            | Event::WebSocketOpened { .. }
            | Event::WebSocketClosed { .. }
            | Event::AlarmObserved { .. }
            | Event::WakeHint { .. }
            | Event::WakeHintAt { .. }
            | Event::OwnerRead { .. }
            | Event::NodeLogRecovered { .. }
            | Event::NudgeNodeLease { .. }
            | Event::NodeLeaseRead { .. }
            | Event::CapacityPeersRead { .. }
            | Event::OwnerCasCompleted { .. }
            | Event::OwnerReleased { .. }
            | Event::SuccessorAdopted { .. }
            | Event::RestoreCompleted { .. }
            | Event::GenerationChanged { .. }
            | Event::RuntimeBroken { .. }
            | Event::BackgroundWork { .. }
            | Event::Published { .. }
            | Event::RuntimeStopped { .. }
            | Event::RuntimeStopFailed { .. }
            | Event::RuntimeStopCancelled { .. }
            | Event::IsolateBusy { .. }
            | Event::Evict { .. }
            | Event::EvictRequested { .. }
            | Event::LoadSampled { .. }
            | Event::InvalidateRemote { .. }
            | Event::NodeFenced
            | Event::ReleaseAll
            | Event::HoldAlarms { .. }
            | Event::Stay
            | Event::HeapsCondemned { .. }
            | Event::Rebalance { .. } => {}
        }
        asked
    }

    /// Judge one effect against what the core was asked before it, and
    /// against the ledger its step left.
    fn answered(
        &mut self,
        who: &str,
        fleet: &mut Fleet<'_>,
        ledger: &Ledger<'_>,
        asked: Asked,
        effect: &Effect,
        hits: &mut Hits<'_>,
    ) {
        if let Some(op) = issued_op(effect) {
            self.ops.issued(who, op, effect, hits);
        }
        match effect {
            Effect::Complete { request, result } => {
                let cell = self.requests.routed(who, *request, hits);
                match (result, cell) {
                    (Ok(Route::Local), Some(cell)) => {
                        let what = || format!("a local route for {cell}");
                        granted(who, ledger, "local-route-unauthoritative", what, hits);
                        self.outputs.ran(*request, cell);
                    }
                    (Ok(Route::Remote { node, epoch, .. }), Some(cell)) => {
                        fleet.routed(who, *request, cell, node, *epoch, hits);
                    }
                    (Ok(Route::Local | Route::Remote { .. }), None) | (Err(_), _) => {}
                }
            }
            Effect::CompleteWorker { request, route } => {
                self.requests.routed(who, *request, hits);
                if let Some(route) = route {
                    let what = || format!("a Worker route on {}", route.cell);
                    granted(who, ledger, "worker-route-unauthoritative", what, hits);
                    self.outputs.ran(*request, &route.cell);
                }
            }
            Effect::Release {
                request,
                channel,
                result,
            } => {
                let channel = channel.as_str();
                self.outputs.released(who, *request, channel, hits);
                if result.is_ok() {
                    // A proof carries its own authority: the fleet
                    // arbitrated it, or an ownership read confirmed the
                    // record after the bucket held the write, so a
                    // successor restores what the output reveals.
                    if !asked.proving {
                        let what = || format!("request {request}'s {channel} output");
                        granted(who, ledger, "output-unauthoritative", what, hits);
                    }
                    self.outputs.acknowledged(who, *request, channel, hits);
                }
            }
            Effect::StartRuntime { op, cell, epoch } => {
                self.runtimes.start(who, *op, cell, *epoch, hits);
            }
            Effect::StopRuntime {
                cell, epoch, cause, ..
            } => {
                self.outputs.stopped(cell);
                self.runtimes.stopped(cell);
                if matches!(cause, StopCause::Evict { .. }) {
                    self.evictions
                        .stopped(who, asked.proved, cell, *epoch, hits);
                }
            }
            Effect::FireAlarm { op, cell, .. } => {
                let what = || format!("{cell}'s alarm");
                granted(who, ledger, "alarm-unauthoritative", what, hits);
                self.runtimes.fired(who, *op, cell, hits);
            }
            Effect::CancelCellActivity { cell, alarm, .. } => {
                if let Some(op) = alarm {
                    self.runtimes.handler_ended(cell, *op);
                }
            }
            Effect::AbortAlarm { op, cell } => self.runtimes.handler_ended(cell, *op),
            // A clean reload opens its predecessor's epoch again in place.
            Effect::Restore { spec, .. } if spec.resume_local => {}
            Effect::Restore { cell, spec, .. } => fleet.restored(who, cell, spec.epoch, hits),
            Effect::EnsureDurable {
                op, cell, epoch, ..
            } => {
                self.evictions.proofs.insert(*op, (cell.clone(), *epoch));
            }
            Effect::EvictionAdmission { request, result } => {
                if matches!(result, Ok(EvictionAdmission::Pending)) {
                    self.evictions.admitted.insert(*request);
                }
            }
            Effect::EvictionFinished { request, .. } => {
                self.evictions.finished(who, *request, hits);
            }
            Effect::AwaitDurable { op, .. } => {
                self.ops.gates.insert(*op);
            }
            Effect::VerifyOwnership { op, .. } => self.ops.verified(who, *op, hits),
            Effect::AbandonEvictionStop { op, .. } => self.ops.abandoned(who, *op, hits),
            Effect::ReconcileWakeEntry { cell, .. } => reconciled(who, ledger, cell, hits),
            Effect::CasOwner {
                cell,
                guard,
                takeover,
                ..
            } => {
                // A claim of its own record is no new ownership.
                if *takeover || *guard == CasGuard::Absent {
                    claimed(who, ledger, cell, hits);
                }
            }
            // A halt is judged once every effect of its step is taken
            // (`Core::halted`). The rest promise a shell nothing that is
            // judged here. Listed by name, so a new effect is classified
            // here before it compiles.
            Effect::Halt { .. }
            | Effect::ScheduleTimer { .. }
            | Effect::ReadSelfNodeLease { .. }
            | Effect::CasNodeLease { .. }
            | Effect::ReadLocalCells
            | Effect::ReadOwner { .. }
            | Effect::ReadNodeLease { .. }
            | Effect::RecoverNodeLog { .. }
            | Effect::ReadCapacityPeers { .. }
            | Effect::ReleaseOwner { .. }
            | Effect::AdoptReleased { .. }
            | Effect::Publish { .. }
            | Effect::CloseWebSocket { .. } => {}
        }
    }

    /// **A fence is atomic.** The step that halts the node has failed
    /// every request it had not routed and every output it held: a late
    /// proof must find nothing left to acknowledge (`fence`).
    fn halted(&self, who: &str, hits: &mut Hits<'_>) {
        if let Some(request) = self.requests.open.first() {
            hits.hit("fence-incomplete", who.to_string(), || {
                format!("{who} halted with request {request} unanswered")
            });
        }
        if let Some((request, channel)) = self.outputs.held.first() {
            hits.hit("fence-incomplete", who.to_string(), || {
                format!("{who} halted holding request {request}'s {channel} output")
            });
        }
    }
}

/// The operation id an effect issues, if it issues one.
fn issued_op(effect: &Effect) -> Option<OpId> {
    match effect {
        Effect::ReadSelfNodeLease { op, .. }
        | Effect::CasNodeLease { op, .. }
        | Effect::ReadOwner { op, .. }
        | Effect::ReadNodeLease { op, .. }
        | Effect::RecoverNodeLog { op, .. }
        | Effect::ReadCapacityPeers { op, .. }
        | Effect::CasOwner { op, .. }
        | Effect::ReleaseOwner { op, .. }
        | Effect::AdoptReleased { op, .. }
        | Effect::Restore { op, .. }
        | Effect::StartRuntime { op, .. }
        | Effect::Publish { op, .. }
        | Effect::EnsureDurable { op, .. }
        | Effect::AwaitDurable { op, .. }
        | Effect::StopRuntime { op, .. }
        | Effect::FireAlarm { op, .. } => Some(*op),
        // These name an operation already issued, though an ownership read
        // may also open a gate (`Ops::verified`).
        Effect::VerifyOwnership { .. } | Effect::AbandonEvictionStop { .. } => None,
        // These carry none.
        Effect::EvictionAdmission { .. }
        | Effect::EvictionFinished { .. }
        | Effect::ScheduleTimer { .. }
        | Effect::ReadLocalCells
        | Effect::ReconcileWakeEntry { .. }
        | Effect::AbortAlarm { .. }
        | Effect::CancelCellActivity { .. }
        | Effect::Complete { .. }
        | Effect::Release { .. }
        | Effect::CompleteWorker { .. }
        | Effect::CloseWebSocket { .. }
        | Effect::Halt { .. } => None,
    }
}

/// **Every grant asks for authority.** Authority is the lease's validity
/// when asked, not a timer that has yet to fire: whatever the core lets
/// run or leave on this node's lease, it grants only while
/// `State::node_authoritative` holds. Each kind of grant is a path of its
/// own through the core, and has a kind of its own.
fn granted(
    who: &str,
    ledger: &Ledger<'_>,
    kind: &'static str,
    what: impl FnOnce() -> String,
    hits: &mut Hits<'_>,
) {
    if !ledger.authoritative {
        hits.hit(kind, who.to_string(), || {
            format!("{who} granted {} while it held no live node lease", what())
        });
    }
}

/// **A draining core claims nothing new.** Every path to a claim refuses
/// another node's cell or an unowned one once the drain has begun
/// (`refuse_new_ownership_during_drain`).
fn claimed(who: &str, ledger: &Ledger<'_>, cell: &str, hits: &mut Hits<'_>) {
    if ledger.draining {
        hits.hit("claim-while-draining", format!("{who} {cell}"), || {
            format!("{who} claimed {cell} from another owner or none while draining")
        });
    }
}

/// **Only a cell with a runtime here settles its wake entry.** A report
/// for a cell that has left describes nothing, and applying it would
/// delete the entry its successor needs (`alarm_observed`).
fn reconciled(who: &str, ledger: &Ledger<'_>, cell: &str, hits: &mut Hits<'_>) {
    let phase = ledger::phase(ledger, cell);
    let held = matches!(
        phase,
        Some(
            Phase::Starting { .. }
                | Phase::Publishing { .. }
                | Phase::Resident { .. }
                | Phase::EnsuringDurability { .. }
                | Phase::Cleaning { .. }
        )
    );
    if !held {
        hits.hit("wake-reconciled-unowned", format!("{who} {cell}"), || {
            format!("{who} reconciled {cell}'s wake entry while holding it in {phase:?}")
        });
    }
}

/// What a step is judged against of the fleet.
struct Fleet<'a> {
    /// Every ownership claim the bucket applied: (cell, epoch, node).
    claims: &'a BTreeSet<(String, Epoch, String)>,
    /// The process that first restored each cell epoch.
    restorers: &'a mut BTreeMap<(String, Epoch), String>,
}

impl Fleet<'_> {
    /// **A route names an owner.** A remote route at an epoch names the
    /// node whose claim installed it: the record's owner, or the peer that
    /// adopted the cell. Epoch zero is a placement attempt, not an owner.
    fn routed(
        &self,
        who: &str,
        request: RequestId,
        cell: &str,
        node: &str,
        epoch: Epoch,
        hits: &mut Hits<'_>,
    ) {
        let claimed = || (self.claims).contains(&(cell.to_string(), epoch, node.to_string()));
        if epoch > 0 && !claimed() {
            hits.hit("route-unclaimed", format!("{who} {cell} {epoch}"), || {
                format!(
                    "{who} routed request {request} for {cell} to {node} at epoch {epoch}, \
                     which no claim of {node} installed"
                )
            });
        }
    }

    /// **An epoch is restored once.** Every activation claims a fresh
    /// epoch first, and a failed restore parks the cell until the next
    /// claim, so no cell epoch is restored a second time, by its process
    /// or any other.
    fn restored(&mut self, who: &str, cell: &str, epoch: Epoch, hits: &mut Hits<'_>) {
        let key = (cell.to_string(), epoch);
        match self.restorers.get(&key) {
            Some(first) => {
                hits.hit("epoch-restored-twice", format!("{cell} {epoch}"), || {
                    format!("{who} restores {cell} epoch {epoch}, which {first} already restored")
                });
            }
            None => {
                self.restorers.insert(key, who.to_string());
            }
        }
    }
}

/// The requests a shell sent its core.
#[derive(Default)]
struct Requests {
    /// The cell of every request sent: none for a Worker request.
    cells: BTreeMap<RequestId, Option<String>>,
    /// The requests neither routed nor cancelled yet, and those routed.
    open: BTreeSet<RequestId>,
    answered: BTreeSet<RequestId>,
    /// The handoff offers the shell has yet to cancel. It cancels every
    /// offer once the offer is decided, routed or not (`accept_handoff`),
    /// and the cancellation drops what the core still remembers of it.
    offers: BTreeSet<RequestId>,
}

impl Requests {
    fn sent(&mut self, request: RequestId, cell: Option<&String>) {
        self.cells.insert(request, cell.cloned());
        self.open.insert(request);
    }

    fn cancelled(&mut self, request: RequestId) {
        self.open.remove(&request);
        self.offers.remove(&request);
    }

    /// **A request is routed once**, and only a request the shell sent:
    /// the shell hands the route to exactly one caller. Returns the
    /// request's cell.
    fn routed(&mut self, who: &str, request: RequestId, hits: &mut Hits<'_>) -> Option<&str> {
        self.open.remove(&request);
        let Some(cell) = self.cells.get(&request) else {
            hits.hit("answer-unasked", format!("{who} {request}"), || {
                format!("{who} routed request {request}, which no shell sent it")
            });
            return None;
        };
        if !self.answered.insert(request) {
            hits.hit("answered-twice", format!("{who} {request}"), || {
                format!("{who} routed request {request} a second time")
            });
        }
        cell.as_deref()
    }
}

/// The outputs a shell holds for its core, and the runtime each request
/// ran on.
#[derive(Default)]
struct Outputs {
    /// The outputs held: (request, channel).
    held: BTreeSet<(RequestId, &'static str)>,
    /// Each locally routed request's cell, and how often that cell's
    /// runtime had stopped here when the request was routed.
    runs: BTreeMap<RequestId, (String, u64)>,
    stops: BTreeMap<String, u64>,
}

impl Outputs {
    /// The core routed `request` to `cell`'s runtime here.
    fn ran(&mut self, request: RequestId, cell: &str) {
        let stops = self.stops.get(cell).copied().unwrap_or(0);
        self.runs.insert(request, (cell.to_string(), stops));
    }

    fn stopped(&mut self, cell: &str) {
        *self.stops.entry(cell.to_string()).or_default() += 1;
    }

    /// **A release answers a held output**, once (`Effect::Release`).
    fn released(
        &mut self,
        who: &str,
        request: RequestId,
        channel: &'static str,
        hits: &mut Hits<'_>,
    ) {
        if !self.held.remove(&(request, channel)) {
            hits.hit("release-unheld", format!("{who} {request}"), || {
                format!("{who} released request {request}'s {channel} output, which no shell held")
            });
        }
    }

    /// **Nothing is acknowledged past its runtime.** A stop of any kind
    /// fails or cancels what the runtime had in flight, so an output is
    /// released as proven only while the runtime that produced it still
    /// runs here.
    fn acknowledged(&self, who: &str, request: RequestId, channel: &str, hits: &mut Hits<'_>) {
        let stopped = (self.runs.get(&request))
            .map(|(cell, stops)| (cell, self.stops.get(cell).copied().unwrap_or(0) - stops));
        let fault = match stopped {
            Some((_, 0)) => return,
            Some((cell, stops)) => {
                format!(" after {cell}'s runtime had stopped {stops} time(s) under it")
            }
            None => ", though it never routed the request locally".to_string(),
        };
        hits.hit("ack-after-stop", format!("{who} {request}"), || {
            format!("{who} released request {request}'s {channel} output as proven{fault}")
        });
    }
}

/// The runtime each cell has on a process, and the alarm handler it runs.
#[derive(Default)]
struct Runtimes {
    /// The start of the runtime each cell has here.
    running: BTreeMap<String, OpId>,
    /// The starts the shell has yet to report, with their cells.
    starting: BTreeMap<OpId, String>,
    /// The alarm handler each cell runs here: fired, and neither finished
    /// nor told to end.
    firing: BTreeMap<String, OpId>,
}

impl Runtimes {
    /// **One runtime per cell.** The core starts a cell's runtime only
    /// once the last one it started here has stopped or failed to start
    /// (`runtime_start_timed_out`).
    fn start(&mut self, who: &str, op: OpId, cell: &str, epoch: Epoch, hits: &mut Hits<'_>) {
        self.starting.insert(op, cell.to_string());
        if let Some(first) = self.running.insert(cell.to_string(), op) {
            hits.hit("runtime-duplicated", format!("{who} {cell}"), || {
                format!(
                    "{who} started {cell} at epoch {epoch} (operation {op}) over the runtime \
                     operation {first} started"
                )
            });
        }
    }

    /// The shell reported start `op`. One that failed left no runtime.
    fn started(&mut self, op: OpId, ok: bool) {
        if let Some(cell) = self.starting.remove(&op) {
            if !ok && self.running.get(&cell) == Some(&op) {
                self.running.remove(&cell);
            }
        }
    }

    fn stopped(&mut self, cell: &str) {
        self.running.remove(cell);
    }

    /// **One alarm handler per cell.** The core fires a cell's alarm only
    /// once the handler it last fired there has finished or was told to end.
    /// The stop of the runtime is not enough: a handler can wait on a call to
    /// a third party that outlives the isolate's turn.
    fn fired(&mut self, who: &str, op: OpId, cell: &str, hits: &mut Hits<'_>) {
        if let Some(first) = self.firing.insert(cell.to_string(), op) {
            hits.hit("alarm-overlap", format!("{who} {cell}"), || {
                format!(
                    "{who} fired {cell}'s alarm (operation {op}) while the handler operation \
                     {first} fired still ran"
                )
            });
        }
    }

    /// The handler `op` fired on `cell` finished or was cancelled.
    fn handler_ended(&mut self, cell: &str, op: OpId) {
        if self.firing.get(cell) == Some(&op) {
            self.firing.remove(cell);
        }
    }
}

/// The evictions a core runs: the proofs it asked for, and the operators
/// it owes an answer.
#[derive(Default)]
struct Evictions {
    /// The cell epoch each eviction proof was asked for.
    proofs: BTreeMap<OpId, (String, Epoch)>,
    /// The operator evictions the core admitted and has not finished.
    admitted: BTreeSet<RequestId>,
}

impl Evictions {
    /// **An eviction stops only a proven cell.** The stop of a voluntary
    /// eviction comes from the step that took its successful durability
    /// proof, of this cell epoch (`Effect::EnsureDurable`): nothing can
    /// commit between. `proved` is the eviction proof that step reported.
    fn stopped(
        &self,
        who: &str,
        proved: Option<OpId>,
        cell: &str,
        epoch: Epoch,
        hits: &mut Hits<'_>,
    ) {
        let proven = (proved.and_then(|op| self.proofs.get(&op)))
            .is_some_and(|(proved, at)| proved == cell && *at == epoch);
        if !proven {
            hits.hit("evicted-unproven", format!("{who} {cell} {epoch}"), || {
                format!(
                    "{who} stopped {cell} epoch {epoch} for an eviction outside the step that \
                     proved it durable"
                )
            });
        }
    }

    /// **An eviction's caller hears once**, and only one the core admitted
    /// as pending (`eviction_notifications`).
    fn finished(&mut self, who: &str, request: RequestId, hits: &mut Hits<'_>) {
        if !self.admitted.remove(&request) {
            hits.hit("eviction-unadmitted", format!("{who} {request}"), || {
                format!(
                    "{who} finished eviction request {request}, which it had not admitted as \
                     pending"
                )
            });
        }
    }
}

/// The operation ids a core has issued.
///
/// **Every effect is versioned.** An operation id names one effect: a
/// completion finds its operation by it, and a stale one finds nothing
/// (`Effect`). So no effect carries an id a second time, and the two
/// effects that name an operation name one already issued, except an
/// ownership read that opens its own gate.
#[derive(Default)]
struct Ops {
    ids: BTreeSet<OpId>,
    /// Those of the output gate's barriers (`Effect::AwaitDurable`, or an
    /// `Effect::VerifyOwnership` that opens one).
    gates: BTreeSet<OpId>,
}

impl Ops {
    fn issued(&mut self, who: &str, op: OpId, effect: &Effect, hits: &mut Hits<'_>) {
        if !self.ids.insert(op) {
            hits.hit("stale-op", format!("{who} {op}"), || {
                format!("{who} issued operation {op} a second time: {effect:?}")
            });
        }
    }

    /// An ownership read either follows a gate's durability proof, under
    /// the gate's id, or opens an ownership-only gate under a new one.
    fn verified(&mut self, who: &str, op: OpId, hits: &mut Hits<'_>) {
        if self.gates.contains(&op) {
            return;
        }
        if self.ids.insert(op) {
            self.gates.insert(op);
            return;
        }
        hits.hit("stale-op", format!("{who} {op}"), || {
            format!("{who} verifies ownership under operation {op}, which is no gate")
        });
    }

    fn abandoned(&self, who: &str, op: OpId, hits: &mut Hits<'_>) {
        if !self.ids.contains(&op) {
            hits.hit("stale-op", format!("{who} {op}"), || {
                format!("{who} abandons stop {op}, which it never issued")
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use celld_logic::wake::AlarmSnapshot;
    use celld_logic::{Channel, EvictSuccess, Failure, HaltReason, RestoreSpec, WorkerRoute};

    use super::super::ledger::tests::Books;
    use super::*;

    const WHO: &str = "n0#1";

    /// A core's step that leaves `books`: the event it took and the
    /// effects it returned.
    fn step_leaving(checker: &mut Checker, books: &Books, event: Event, effects: &[Effect]) {
        let asked = checker.core_asked(WHO, &event);
        checker.core_answered(0, WHO, asked, effects, &books.ledger());
    }

    /// A step that leaves the books in order.
    fn step(checker: &mut Checker, event: Event, effects: &[Effect]) {
        step_leaving(checker, &Books::default(), event, effects);
    }

    fn request(request: RequestId) -> Event {
        let cell = "c0".to_string();
        Event::Request { request, cell }
    }

    fn local(request: RequestId) -> Effect {
        let result = Ok(Route::Local);
        Effect::Complete { request, result }
    }

    fn output(request: RequestId) -> Event {
        Event::Output {
            request,
            channel: Channel::Response,
            position: None,
            observed: None,
            epoch: None,
        }
    }

    fn release(request: RequestId) -> Effect {
        Effect::Release {
            request,
            channel: Channel::Response,
            result: Ok(()),
        }
    }

    fn start(op: OpId) -> Effect {
        let (cell, epoch) = ("c0".to_string(), 1);
        Effect::StartRuntime { op, cell, epoch }
    }

    fn stop(op: OpId, cause: StopCause) -> Effect {
        Effect::StopRuntime {
            op,
            cell: "c0".to_string(),
            epoch: 1,
            cause,
            bounded: false,
        }
    }

    fn restore(op: OpId) -> Effect {
        Effect::Restore {
            op,
            cell: "c0".to_string(),
            spec: RestoreSpec {
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            },
        }
    }

    fn fire(op: OpId) -> Effect {
        Effect::FireAlarm {
            op,
            cell: "c0".to_string(),
            epoch: 1,
            scheduled_ms: 0,
        }
    }

    /// The steps of one process: each event, and the effects the core
    /// returned for it.
    type Steps = Vec<(Event, Vec<Effect>)>;

    const EVICT: StopCause = StopCause::Evict { rebalance: false };

    #[test]
    fn a_core_that_keeps_its_contract_is_not_watched() {
        let mut checker = Checker::default();
        checker.claim_applied(0, "c0", 1, "n0");
        step(&mut checker, request(1), &[restore(1), start(2)]);
        step(&mut checker, Event::BeginPreserve, &[local(1)]);
        step(&mut checker, output(1), &[release(1)]);
        let ensure = Effect::EnsureDurable {
            op: 3,
            cell: "c0".to_string(),
            epoch: 1,
            revocable: true,
        };
        step(&mut checker, Event::BeginPreserve, &[ensure]);
        let proved = Event::DurabilityChecked {
            op: 3,
            result: Ok(()),
        };
        step(&mut checker, proved, &[stop(4, EVICT)]);
        step(&mut checker, request(2), &[start(5), fire(6)]);
        let finished = Event::AlarmFinished {
            op: 6,
            cell: "c0".to_string(),
            epoch: 1,
            now_ms: 0,
            now_mono_ms: 0,
            result: Err(Failure::Definite),
        };
        step(&mut checker, finished, &[fire(7)]);
        assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
    }

    #[test]
    fn each_broken_effect_is_watched() {
        let halt = Effect::Halt {
            code: 3,
            reason: HaltReason::NodeLeaseExpired,
        };
        let remote = |epoch| Effect::Complete {
            request: 1,
            result: Ok(Route::Remote {
                node: "n1".to_string(),
                addr: "n1".to_string(),
                epoch,
                peer_protocol: 1,
            }),
        };
        let finished = Effect::EvictionFinished {
            request: 9,
            result: Ok(EvictSuccess::Evicted),
        };
        let admitted = Effect::EvictionAdmission {
            request: 9,
            result: Ok(EvictionAdmission::Pending),
        };
        let verify = Effect::VerifyOwnership {
            op: 1,
            cell: "c0".to_string(),
            epoch: 1,
        };
        let unproven = Event::DurabilityChecked {
            op: 3,
            result: Err(Failure::Definite),
        };
        // Each case: the kind, and the steps of a core that breaks it.
        let cases: Vec<(&str, Steps)> = vec![
            (
                "answer-unasked",
                vec![(Event::BeginPreserve, vec![local(1)])],
            ),
            (
                "answered-twice",
                vec![(request(1), vec![local(1), local(1)])],
            ),
            ("route-unclaimed", vec![(request(1), vec![remote(2)])]),
            (
                "release-unheld",
                vec![(request(1), vec![local(1), release(1)])],
            ),
            (
                "ack-after-stop",
                vec![
                    (request(1), vec![local(1)]),
                    (output(1), vec![stop(2, StopCause::Reset), release(1)]),
                ],
            ),
            ("ack-after-stop", vec![(output(1), vec![release(1)])]),
            ("evicted-unproven", vec![(unproven, vec![stop(4, EVICT)])]),
            (
                "runtime-duplicated",
                vec![(request(1), vec![start(1), start(2)])],
            ),
            (
                "epoch-restored-twice",
                vec![(request(1), vec![restore(1), restore(2)])],
            ),
            (
                "stale-op",
                vec![(request(1), vec![start(1), stop(1, StopCause::Reset)])],
            ),
            ("stale-op", vec![(request(1), vec![start(1), verify])]),
            (
                "eviction-unadmitted",
                vec![(Event::BeginPreserve, vec![finished.clone()])],
            ),
            (
                "eviction-unadmitted",
                vec![(
                    Event::BeginPreserve,
                    vec![admitted, finished.clone(), finished],
                )],
            ),
            ("alarm-overlap", vec![(request(1), vec![fire(1), fire(2)])]),
            ("fence-incomplete", vec![(request(1), vec![halt.clone()])]),
            (
                "fence-incomplete",
                vec![(request(1), vec![local(1)]), (output(1), vec![halt])],
            ),
        ];
        for (kind, steps) in cases {
            let mut checker = Checker::default();
            for (event, effects) in steps {
                step(&mut checker, event, &effects);
            }
            assert_eq!(checker.watched_kinds(), [kind], "{kind}");
        }
        // A capacity placement names no owner, so it needs no claim.
        let mut checker = Checker::default();
        step(&mut checker, request(1), &[remote(0)]);
        assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
    }

    #[test]
    fn each_grant_without_a_live_lease_is_watched() {
        let lapsed = Books {
            unauthoritative: true,
            ..Books::default()
        };
        let worker = Effect::CompleteWorker {
            request: 1,
            route: Some(WorkerRoute {
                cell: "c0".to_string(),
                epoch: 1,
            }),
        };
        let asked = Event::WorkerRequest { request: 1 };
        let cases = [
            ("local-route-unauthoritative", request(1), local(1)),
            ("worker-route-unauthoritative", asked, worker),
            ("alarm-unauthoritative", Event::BeginPreserve, fire(1)),
        ];
        for (kind, event, effect) in cases {
            let mut checker = Checker::default();
            step_leaving(&mut checker, &lapsed, event, &[effect]);
            assert_eq!(checker.watched_kinds(), [kind]);
        }
        // An output is a grant unless the step that releases it took the
        // proof of its gate.
        let verified = Event::OwnershipVerified {
            op: 1,
            result: Ok(()),
        };
        let cases: [(Event, &[&str]); 2] = [
            (Event::BeginPreserve, &["output-unauthoritative"]),
            (verified, &[]),
        ];
        for (releasing, expected) in cases {
            let mut checker = Checker::default();
            step(&mut checker, request(1), &[local(1)]);
            step(&mut checker, output(1), &[]);
            step_leaving(&mut checker, &lapsed, releasing, &[release(1)]);
            assert_eq!(checker.watched_kinds(), expected);
        }
    }

    #[test]
    fn a_claim_or_a_reconcile_the_ledger_forbids_is_watched() {
        let claim = Effect::CasOwner {
            op: 1,
            cell: "c0".to_string(),
            guard: CasGuard::Absent,
            epoch: 1,
            takeover: false,
        };
        let reconcile = Effect::ReconcileWakeEntry {
            cell: "c0".to_string(),
            alarm: AlarmSnapshot::without_wake(None),
        };
        let draining = Books {
            draining: true,
            ..Books::default()
        };
        let left = Books {
            phase: Some(Phase::Dormant { epoch: 1 }),
            ..Books::default()
        };
        let cases: [(&Books, &Effect, &[&str]); 4] = [
            (&draining, &claim, &["claim-while-draining"]),
            (&left, &reconcile, &["wake-reconciled-unowned"]),
            (&Books::default(), &claim, &[]),
            (&Books::default(), &reconcile, &[]),
        ];
        for (books, effect, expected) in cases {
            let mut checker = Checker::default();
            let effects = std::slice::from_ref(effect);
            step_leaving(&mut checker, books, Event::BeginPreserve, effects);
            assert_eq!(checker.watched_kinds(), expected);
        }
    }
}
