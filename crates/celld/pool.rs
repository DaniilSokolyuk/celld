// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Isolate admission and deadlines are in the V8 arm outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]

//! The isolate pool: the shell around `celld_logic::isolate`.
//!
//! One multi-threaded tokio runtime owns every socket and timer. Isolates
//! belong to no thread — `v8::Locker` installs the entering thread's
//! per-isolate state, so any worker can take an isolate and run a turn in it.
//! This module owns the isolates and the counters; every choice about which
//! isolate, when to grow, what to shed and what to retire is made by
//! `celld_logic::isolate` and merely performed here.
//!
//! **The gate exists so nothing blocks.** `SharedIsolate::lock()` blocks
//! until its holder releases. Every path here takes the slot's async permit
//! first, so that blocking lock is uncontended by construction. A `lock()`
//! reached without the permit would park a tokio worker on V8, which is the
//! one thing this runtime refuses to do.
//!
//! **Turns never hold the last worker.** A turn runs JavaScript and SQL
//! synchronously, and one statement can take minutes. The same workers accept
//! connections, answer the health check and take the log appends of the other
//! nodes, so [`RunningTurns`] keeps one of them out of every turn. That one is
//! asleep while the others answer, see [`crate::spare_worker`]. It cannot take
//! every task of a worker that a turn holds, so a turn that becomes long gives its
//! worker back, see [`crate::long_turn`].

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::RwLock;

use anyhow::Result;
use celld_logic::isolate::HeapId;
use celld_logic::isolate::IsolateId;
use celld_logic::isolate::IsolateLoad;
use celld_logic::isolate::Placement;
use celld_logic::isolate::PoolLimits;
use celld_logic::isolate::PoolLoad;
use celld_logic::isolate::Refusal;

use crate::js;

pub use crate::engine_api::AdmitError;
pub use crate::engine_api::PoolCensus;

/// Heap identity is process-wide because pressure policy compares cells from
/// every script pool and every draining generation. A counter inside `Pool`
/// would reproduce the collision this identity prevents. The core treats the
/// value as opaque, so its allocation order is not a deterministic decision.
static NEXT_HEAP_ID: AtomicU64 = AtomicU64::new(1);

fn next_heap_id() -> HeapId {
    let value = NEXT_HEAP_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .expect("V8 heap identity space exhausted");
    HeapId::new(value)
}

/// How many turns run at the same time, on all isolates of the node.
struct RunningTurns {
    /// One permit for each worker that a turn can hold. A turn that waits for a
    /// permit waits as a task and holds no worker.
    workers: tokio::sync::Semaphore,
    /// The turns beyond these. Each runs on a thread of its own, so this bounds
    /// the memory of the threads. Tokio's blocking pool, which supplies them
    /// and also does the other blocking work, has 512.
    beyond: tokio::sync::Semaphore,
    /// When a turn last took or returned one of `workers`.
    changed_ms: AtomicU64,
}

static RUNNING_TURNS: std::sync::LazyLock<RunningTurns> = std::sync::LazyLock::new(|| {
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    RunningTurns::new(running_turns(workers), 64)
});

/// The right of one turn to run.
struct RunningTurn {
    turns: &'static RunningTurns,
    _permit: tokio::sync::SemaphorePermit<'static>,
    beyond: bool,
}

impl RunningTurns {
    /// When no permit has changed hands for this long while a turn waits, long
    /// turns hold all of them. A container whose CPU quota is used up stands
    /// still for less than 100 ms at a time, so short turns do not look so.
    const STALL_MS: u64 = 250;

    fn new(workers: usize, beyond: usize) -> Self {
        Self {
            workers: tokio::sync::Semaphore::new(workers),
            beyond: tokio::sync::Semaphore::new(beyond),
            changed_ms: AtomicU64::new(0),
        }
    }

    async fn acquire(&'static self) -> RunningTurn {
        const OPEN: &str = "the permits of the turns are never closed";
        let running = |permit, beyond| {
            let turn = RunningTurn {
                turns: self,
                _permit: permit,
                beyond,
            };
            turn.changed();
            turn
        };
        if let Ok(permit) = self.workers.try_acquire() {
            return running(permit, false);
        }
        let mut permit = std::pin::pin!(self.workers.acquire());
        loop {
            let changed_ms = self.changed_ms.load(Ordering::Relaxed);
            let deadline_ms = changed_ms + Self::STALL_MS;
            match crate::asyncrt::timeout_at(deadline_ms, &mut permit).await {
                Ok(permit) => return running(permit.expect(OPEN), false),
                Err(_) if self.changed_ms.load(Ordering::Relaxed) == changed_ms => {
                    // The turn keeps its place in the queue of the workers. A
                    // permit that comes free is given to it there, and it must
                    // take it, or a worker is idle while turns wait.
                    crate::asyncrt::select_biased! {
                        "a turn on a worker costs less than one on a thread of its own";
                        permit = &mut permit => return running(permit.expect(OPEN), false),
                        permit = self.beyond.acquire() => {
                            return running(permit.expect(OPEN), true);
                        }
                    }
                }
                Err(_) => {}
            }
        }
    }
}

impl RunningTurn {
    fn changed(&self) {
        if !self.beyond {
            let now_ms = crate::asyncrt::mono_ms();
            self.turns.changed_ms.store(now_ms, Ordering::Relaxed);
        }
    }

    /// Taking the last worker would stop the node, so a turn beyond the
    /// permits hands its worker over. The other turns do so only when they
    /// become long, see [`crate::long_turn`]: a change of threads costs more
    /// than a short turn.
    fn run<T>(&self, isolate: Option<v8::IsolateHandle>, turn: impl FnOnce() -> T) -> T {
        if self.beyond {
            return crate::asyncrt::in_place(turn);
        }
        let _held = crate::long_turn::begin(isolate);
        turn()
    }
}

impl Drop for RunningTurn {
    fn drop(&mut self) {
        self.changed();
    }
}

/// Whether turns hold every worker they can have, and each has run for longer
/// than a short one does.
pub(crate) fn long_turns_hold_the_workers() -> bool {
    const LONG_MS: u64 = 50;
    let changed_ms = RUNNING_TURNS.changed_ms.load(Ordering::Relaxed);
    RUNNING_TURNS.workers.available_permits() == 0
        && crate::asyncrt::mono_ms() > changed_ms + LONG_MS
}

/// The production runtime has the workers of [`host_workers`]. A test can have
/// a single one.
fn running_turns(workers: usize) -> usize {
    workers.saturating_sub(1).max(1)
}

/// The Tokio workers of a node: those that run turns, and one that never does,
/// which [`crate::spare_worker`] lets in when it is needed.
///
/// `CELLD_TOKIO_THREADS` sets the first number, which is otherwise the CPU
/// count, and that is one in a container with less than one CPU. A higher one
/// would make each request there dearer, because its tasks then change threads
/// more often, and long turns do not need it.
pub fn host_workers(configured: Option<usize>, cpus: usize) -> usize {
    configured.unwrap_or(cpus).saturating_add(1)
}

/// Bound the producer replies that can wait for one Queue's shared commit and
/// durability proof. Four 64-call groups can overlap, and a stopped bucket
/// still cannot retain an unbounded number of promises or copied bodies.
pub(crate) const MAX_QUEUE_PRODUCER_EVENTS_PER_CELL: usize = 256;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum TurnLane {
    Stateless,
    Cell(String),
}

#[derive(Default)]
struct TurnSchedule {
    current: Option<TurnLane>,
    ready: std::collections::VecDeque<TurnLane>,
    waiting: std::collections::HashMap<
        TurnLane,
        std::collections::VecDeque<tokio::sync::oneshot::Sender<()>>,
    >,
}

#[derive(Default)]
struct TurnScheduler {
    schedule: Mutex<TurnSchedule>,
}

struct TurnPermit<'a>(&'a TurnScheduler);

/// A place in the turn queue. `release` skips a waiter that was dropped before
/// its grant. A waiter dropped after its grant holds the turn without a
/// permit, so it hands the turn on.
struct TurnWaiter<'a> {
    scheduler: &'a TurnScheduler,
    receive: tokio::sync::oneshot::Receiver<()>,
}

impl Drop for TurnWaiter<'_> {
    fn drop(&mut self) {
        // The grant is sent under the schedule's lock. After `close`, it was
        // either sent and is read here, or it fails and `release` goes on.
        // `acquire` has read the grant that it turned into a permit.
        self.receive.close();
        if self.receive.try_recv().is_ok() {
            self.scheduler.release();
        }
    }
}

impl TurnScheduler {
    async fn acquire(&self, lane: TurnLane) -> TurnPermit<'_> {
        let receive = {
            let mut schedule = self.schedule.lock().expect("turn scheduler poisoned");
            if schedule.current.is_none() {
                schedule.current = Some(lane);
                None
            } else {
                let (send, receive) = tokio::sync::oneshot::channel();
                if !schedule.waiting.contains_key(&lane) && schedule.current.as_ref() != Some(&lane)
                {
                    schedule.ready.push_back(lane.clone());
                }
                schedule.waiting.entry(lane).or_default().push_back(send);
                Some(receive)
            }
        };
        if let Some(receive) = receive {
            let mut waiter = TurnWaiter {
                scheduler: self,
                receive,
            };
            let _ = (&mut waiter.receive).await;
        }
        TurnPermit(self)
    }

    fn release(&self) {
        let mut schedule = self.schedule.lock().expect("turn scheduler poisoned");
        let current = schedule
            .current
            .take()
            .expect("a released turn scheduler has a current lane");
        if schedule
            .waiting
            .get(&current)
            .is_some_and(|waiters| !waiters.is_empty())
        {
            schedule.ready.push_back(current);
        }
        while let Some(lane) = schedule.ready.pop_front() {
            let (send, keep_lane) = {
                let waiters = schedule
                    .waiting
                    .get_mut(&lane)
                    .expect("a ready turn lane has waiters");
                (waiters.pop_front().unwrap(), !waiters.is_empty())
            };
            if !keep_lane {
                schedule.waiting.remove(&lane);
            }
            if send.send(()).is_ok() {
                schedule.current = Some(lane);
                return;
            }
            if keep_lane {
                schedule.ready.push_back(lane);
            }
        }
    }
}

impl Drop for TurnPermit<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(crate) struct QueueProducerPermit {
    slot: Arc<Slot>,
    scope: String,
}

impl Drop for QueueProducerPermit {
    fn drop(&mut self) {
        self.slot.release_queue_producer(&self.scope);
    }
}

type WhenFull = Box<dyn Fn(Arc<Slot>) + Send + Sync>;

/// One isolate, and everything the decision core needs to know about it.
pub struct Slot {
    when_full: OnceLock<WhenFull>,
    /// The index used only inside this pool's placement snapshot and slot
    /// vector. Distinct pools can use the same value.
    pub id: IsolateId,
    /// This slot, for an op of one of its turns to reach it: a facet of the
    /// script's own class runs in the isolate of the object that holds it.
    me: std::sync::Weak<Slot>,
    /// The identity reported to node-wide Actor and pressure policy.
    heap_id: HeapId,
    /// The async gate, holding the isolate it guards. Locking this is what
    /// makes the V8 `Locker` beneath it uncontended.
    ///
    /// `None` once the isolate has been retired and freed. Retirement only
    /// frees a slot that is drained — no turns, no affiliations — and a
    /// retiring slot is filtered out of every placement decision, so nothing
    /// that holds a cell or an affiliation can arrive afterwards. Anything else
    /// enters through [`Slot::turn_unless_freed`].
    worker: tokio::sync::Mutex<Option<js::Worker>>,
    turn_scheduler: TurnScheduler,
    queue_producers: Mutex<std::collections::HashMap<String, usize>>,
    turns: AtomicUsize,
    /// When the turn that has the isolate began, or 0.
    turn_began_ms: AtomicU64,
    requests: AtomicUsize,
    /// The pool's admission bell, cloned into every slot so an
    /// `Affiliation` drop can ring it without holding the pool.
    freed: Arc<tokio::sync::Notify>,
    /// The pool's reclaim bell, rung when a retiring isolate may have
    /// drained. `None` for a standalone slot: nothing frees or replaces it,
    /// so [`Slot::condemn`] cannot apply to it.
    reclaim: Option<Arc<tokio::sync::Notify>>,
    /// Behind the worker, so that it goes after it.
    unfreed: OnceLock<Unfreed>,
    /// The slot holds a Worker Loader's Worker, so the facets it runs belong
    /// to the root that started them rather than to this isolate.
    loaded_worker: bool,
    /// Cells whose realm lives in this isolate. Not a count of live work: a
    /// cell stays until it is evicted or handed to another node, which is
    /// why `retire` refuses an isolate holding any.
    cells: AtomicUsize,
    // Reservations can adopt out of order; only completed adoptions count
    // toward the collection boundary. Residency drop retires both counts.
    adopted_cells: AtomicUsize,
    retiring: AtomicBool,
    /// Retired by [`Slot::condemn`], so its cells have to move.
    condemned: AtomicBool,
    /// The heap of the isolate, which placement reads without entering it.
    /// `None` for a slot outside a pool.
    heap: Option<Arc<js::HeapLimitState>>,
    #[cfg(celld_internal_tests)]
    turn_observations: Mutex<Vec<String>>,
}

thread_local! {
    static CURRENT_SLOT: std::cell::RefCell<Option<std::sync::Weak<Slot>>> =
        const { std::cell::RefCell::new(None) };
}

/// The slot whose turn this thread runs, for an op that must reach its own
/// isolate again after the turn.
pub(crate) fn current_slot() -> Option<Arc<Slot>> {
    CURRENT_SLOT.with_borrow(|slot| slot.as_ref().and_then(std::sync::Weak::upgrade))
}

impl Slot {
    fn observe(&self) -> IsolateLoad {
        IsolateLoad {
            turns: self.turns.load(Ordering::Relaxed),
            requests: self.requests.load(Ordering::Relaxed),
            cells: self.cells.load(Ordering::Relaxed),
            retiring: self.retiring.load(Ordering::Relaxed),
            heap_crowded: self.heap.as_ref().is_some_and(|heap| heap.crowded()),
        }
    }

    /// The events that hold this isolate, also those that have not begun.
    pub(crate) fn admitted_events(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    /// Enter the isolate for one turn and run `f` inside it.
    ///
    /// Only the gate is awaited; `f` is synchronous by type, so holding the
    /// isolate across an await is unwritable rather than a rule a comment
    /// asks callers to remember.
    pub async fn turn<T>(&self, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        self.turn_in(TurnLane::Stateless, f)
            .await
            .unwrap_or_else(|| self.entered_freed())
    }

    /// Enter the isolate for one turn, or return `None` if it was freed.
    ///
    /// For a caller that holds neither a cell of this isolate nor an
    /// affiliation: the last cell can leave before the turn, and maintenance
    /// then frees the isolate. The lock of the turn decides, so a look at the
    /// counters beforehand is not needed and would not be enough.
    pub(crate) async fn turn_unless_freed<T>(
        &self,
        f: impl FnOnce(&mut js::Worker) -> T,
    ) -> Option<T> {
        self.turn_in(TurnLane::Stateless, f).await
    }

    /// Collect in this isolate for its buffers.
    pub(crate) async fn collect_buffers(&self) {
        let asked = |worker: &mut js::Worker| {
            if let Some(heap) = worker.heap_gauge() {
                heap.buffers.ask();
            }
        };
        self.turn_unless_freed(asked).await;
    }

    /// End this isolate if it takes the node with it: see [`crate::node_room`].
    pub(crate) async fn leave_the_node_alive(&self) {
        // One that is in a turn looks there.
        if let Some(heap) = &self.heap {
            heap.look_soon();
        }
        self.turn_unless_freed(|worker| worker.leave_the_node_alive())
            .await;
    }

    /// Enter one cell turn through a round-robin lane for that cell. A hot
    /// cell can retain its next place, but it cannot take the next place from
    /// another cell that already waits on the same isolate.
    pub async fn turn_cell<T>(&self, scope: &str, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        self.turn_in(TurnLane::Cell(scope.to_string()), f)
            .await
            .unwrap_or_else(|| self.entered_freed())
    }

    /// Whether the turn that has the isolate has had it for a second.
    pub fn in_long_turn(&self) -> bool {
        const LONG_MS: u64 = 1_000;
        let began_ms = self.turn_began_ms.load(Ordering::Relaxed);
        began_ms > 0 && crate::asyncrt::mono_ms() >= began_ms + LONG_MS
    }

    /// [`Self::turn_cell`], or `None` when the isolate is in a long turn. `f` has not run
    /// then. A turn that only waits behind short ones waits on.
    pub async fn turn_unless_busy<T>(
        &self,
        scope: &str,
        f: impl FnOnce(&mut js::Worker) -> T,
    ) -> Option<T> {
        const LOOK: std::time::Duration = std::time::Duration::from_millis(100);
        let mut turn = std::pin::pin!(self.turn_cell(scope, f));
        loop {
            if let Ok(done) = crate::asyncrt::timeout(LOOK, &mut turn).await {
                return Some(done);
            }
            if self.in_long_turn() {
                return None;
            }
        }
    }

    fn entered_freed(&self) -> ! {
        panic!("entered isolate {} after it was freed", self.id)
    }

    /// `None` if the isolate was freed. `f` has not run then.
    async fn turn_in<T>(&self, lane: TurnLane, f: impl FnOnce(&mut js::Worker) -> T) -> Option<T> {
        struct Counted<'a>(&'a Slot);
        impl Drop for Counted<'_> {
            fn drop(&mut self) {
                self.0.turns.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.turns.fetch_add(1, Ordering::Relaxed);
        let _turn = Counted(self);
        let _scheduled = self.turn_scheduler.acquire(lane.clone()).await;
        let mut worker = self.worker.lock().await;
        let worker = worker.as_mut()?;
        struct Began<'a>(&'a AtomicU64);
        impl Drop for Began<'_> {
            fn drop(&mut self) {
                self.0.store(0, Ordering::Relaxed);
            }
        }
        // Also while it waits for a worker, which others can hold as long.
        let began_ms = crate::asyncrt::mono_ms().max(1);
        self.turn_began_ms.store(began_ms, Ordering::Relaxed);
        let _began = Began(&self.turn_began_ms);
        #[cfg(celld_internal_tests)]
        self.turn_observations.lock().unwrap().push(match lane {
            TurnLane::Stateless => "stateless".to_string(),
            TurnLane::Cell(scope) => scope,
        });
        // Taken last, and no await follows, so a permit is held only by a turn
        // that runs.
        let running = RUNNING_TURNS.acquire().await;
        Some(running.run(worker.interrupt_handle(), || {
            let _turn = js::turn_limit::begin();
            let previous = CURRENT_SLOT.replace(Some(self.me.clone()));
            let result = f(worker);
            worker.record_heap_use();
            worker.look_before_the_turn_ends();
            CURRENT_SLOT.set(previous);
            result
        }))
    }

    /// Reserve one event through its complete lifetime, including the reply
    /// gate. Releasing at the gate would let stalled storage retain unbounded
    /// promises and copied bodies. Cell turn fairness is enforced separately.
    pub(crate) fn queue_producer(self: &Arc<Self>, scope: &str) -> Option<QueueProducerPermit> {
        let mut producers = self
            .queue_producers
            .lock()
            .expect("Queue producer admission poisoned");
        let outstanding = producers.entry(scope.to_string()).or_default();
        if *outstanding >= MAX_QUEUE_PRODUCER_EVENTS_PER_CELL {
            return None;
        }
        *outstanding += 1;
        Some(QueueProducerPermit {
            slot: self.clone(),
            scope: scope.to_string(),
        })
    }

    fn release_queue_producer(&self, scope: &str) {
        let mut producers = self
            .queue_producers
            .lock()
            .expect("Queue producer admission poisoned");
        let outstanding = producers
            .get_mut(scope)
            .expect("a Queue producer permit has an admission");
        *outstanding -= 1;
        if *outstanding == 0 {
            producers.remove(scope);
        }
    }

    /// Mark a request as living in this isolate. Held for the request's whole
    /// life, including while it is suspended, because its promise stays in
    /// this heap and every later turn must come back here.
    pub fn affiliate(self: &Arc<Self>) -> Affiliation {
        self.requests.fetch_add(1, Ordering::Relaxed);
        Affiliation(self.clone())
    }

    /// A slot holding a Worker Loader's Worker.
    pub(crate) fn loaded_worker(worker: js::Worker) -> Arc<Self> {
        Self::outside_pool(worker, true)
    }

    /// A slot holding a Worker outside a placement pool.
    ///
    /// A dynamic Worker owns exactly one isolate, so it needs no
    /// admission, growth, or retirement policy.
    fn outside_pool(worker: js::Worker, loaded_worker: bool) -> Arc<Self> {
        let heap = worker.heap_gauge();
        Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id: 0,
            heap_id: next_heap_id(),
            worker: tokio::sync::Mutex::new(Some(worker)),
            turn_scheduler: TurnScheduler::default(),
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            turn_began_ms: AtomicU64::new(0),
            requests: AtomicUsize::new(0),
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: None,
            unfreed: OnceLock::new(),
            when_full: OnceLock::new(),
            loaded_worker,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            retiring: AtomicBool::new(false),
            condemned: AtomicBool::new(false),
            heap,
            #[cfg(celld_internal_tests)]
            turn_observations: Mutex::new(Vec::new()),
        })
    }

    /// Whether this slot holds a Worker Loader's Worker.
    pub(crate) fn is_loaded_worker(&self) -> bool {
        self.loaded_worker
    }

    #[cfg(celld_internal_tests)]
    pub fn for_test(worker: js::Worker) -> Arc<Self> {
        Self::outside_pool(worker, false)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn vacant_for_request_cancellation_test() -> Arc<Self> {
        Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id: 0,
            heap_id: HeapId::new(0),
            worker: tokio::sync::Mutex::new(None),
            turn_scheduler: TurnScheduler::default(),
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            turn_began_ms: AtomicU64::new(0),
            requests: AtomicUsize::new(0),
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: None,
            unfreed: OnceLock::new(),
            when_full: OnceLock::new(),
            loaded_worker: false,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            retiring: AtomicBool::new(false),
            condemned: AtomicBool::new(false),
            heap: None,
            turn_observations: Mutex::new(Vec::new()),
        })
    }

    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub async fn hold_turn_for_test(&self) -> impl Drop + '_ {
        self.worker.lock().await
    }

    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub fn queued_turns_for_test(&self) -> usize {
        self.turns.load(Ordering::Relaxed)
    }

    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub fn reset_turn_observations_for_test(&self) {
        self.turn_observations.lock().unwrap().clear();
    }

    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub fn turn_observations_for_test(&self) -> Vec<String> {
        self.turn_observations.lock().unwrap().clone()
    }

    /// Give this isolate a cell's realm. Held for as long as the cell lives
    /// here, which is what stops the isolate being retired underneath it.
    fn house(self: &Arc<Self>, max_cells: usize) -> Residency {
        let cells = self.cells.fetch_add(1, Ordering::Relaxed) + 1;
        debug_assert!(cells <= max_cells);
        Residency {
            slot: self.clone(),
            max_cells,
            adopted: false,
        }
    }

    pub fn is_retiring(&self) -> bool {
        self.retiring.load(Ordering::Relaxed)
    }

    /// Retire this isolate because its guest can no longer run in it, and
    /// ask the pool to free it once it drains. Returns whether the slot
    /// belongs to a pool that can do both.
    ///
    /// Placement already skips a retiring slot, so the next request grows a
    /// fresh isolate instead. Leaving the dead isolate to placement is the
    /// failure this prevents: it fails each request in about a millisecond,
    /// so it carries the fewest turns and `place` hands it nearly every
    /// request. [`reap`](Self::reap) does not know it is dead, and on a
    /// four-isolate node it retired the three healthy isolates first, one
    /// per 30 s pass, so one fatal Python error failed that node's traffic
    /// for 94 s.
    ///
    /// The bell, not the 30 s reap, frees the heap: a guest that fails on
    /// every start would otherwise hold one dead heap per failure until the
    /// next tick, and a Python heap is tens of megabytes.
    ///
    /// A cell pool has no task on the bell. A condemned cell isolate takes no
    /// new cell, the core moves the cells that it has (`condemned_heaps`), and
    /// the next maintenance pass after the last of them frees it.
    pub(crate) fn condemn(&self, reason: &str) -> bool {
        let Some(reclaim) = &self.reclaim else {
            if let (true, Some(told), Some(me)) =
                (self.heap_full(), self.when_full.get(), self.me.upgrade())
            {
                told(me);
            }
            return false;
        };
        self.retiring.store(true, Ordering::Relaxed);
        if !self.condemned.swap(true, Ordering::Relaxed) {
            tracing::warn!(isolate = %self.heap_id, slot = self.id, reason, "isolate condemned");
            NEWLY_CONDEMNED.store(true, Ordering::Relaxed);
            self.unfreed.get_or_init(Unfreed::new);
        }
        reclaim.notify_one();
        true
    }

    /// Whether no event lives in the isolate and no turn runs or waits.
    pub(crate) fn is_idle(&self) -> bool {
        self.requests.load(Ordering::Relaxed) == 0 && self.turns.load(Ordering::Relaxed) == 0
    }

    /// See [`js::HeapLimitState::full`].
    pub(crate) fn heap_full(&self) -> bool {
        self.heap.as_ref().is_some_and(|heap| heap.full())
    }

    /// Whom to tell when the heap of a slot outside a pool is full.
    pub(crate) fn when_its_heap_is_full(&self, told: WhenFull) {
        let _ = self.when_full.set(told);
    }

    fn left(&self) {
        if self.condemned.load(Ordering::Relaxed) {
            LEFT_CONDEMNED.store(true, Ordering::Relaxed);
        }
    }

    /// The node-wide identity of this slot's currently installed V8 heap.
    pub fn heap_id(&self) -> HeapId {
        self.heap_id
    }

    fn is_reusable(&self) -> bool {
        let load = self.observe();
        if !celld_logic::isolate::may_free(&load) || load.cells != 0 {
            return false;
        }
        self.worker.try_lock().is_ok_and(|worker| worker.is_none())
    }
}

/// A request's claim on the isolate that ran its first turn.
pub struct Affiliation(Arc<Slot>);

impl Affiliation {
    pub fn slot(&self) -> &Arc<Slot> {
        &self.0
    }
}

/// An isolate was condemned, and the Actor has not moved its cells yet.
pub(crate) static NEWLY_CONDEMNED: AtomicBool = AtomicBool::new(false);
static LEFT_CONDEMNED: AtomicBool = AtomicBool::new(false);

/// The condemned isolates that are still in the memory.
static UNFREED: AtomicU64 = AtomicU64::new(0);

/// One of [`UNFREED`].
struct Unfreed;

impl Unfreed {
    fn new() -> Self {
        UNFREED.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for Unfreed {
    fn drop(&mut self) {
        UNFREED.fetch_sub(1, Ordering::Relaxed);
    }
}

/// An isolate that ended because its heap was full leaves up to all the memory of a small
/// node behind, for the moment until another thread has taken it apart. The next one would
/// start beside it. So in a node that is short a request waits for that, but not for long:
/// an isolate goes only when its last event has ended.
async fn wait_for_ended_isolates() {
    const LONGEST_MS: u64 = 2_000;
    if UNFREED.load(Ordering::Relaxed) == 0 {
        return;
    }
    let until_ms = crate::asyncrt::mono_ms() + LONGEST_MS;
    while UNFREED.load(Ordering::Relaxed) > 0
        && crate::asyncrt::mono_ms() < until_ms
        && crate::node_room::is_short()
    {
        crate::asyncrt::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// Whether an event or a cell has left a condemned isolate since the last question.
pub fn left_a_condemned_isolate() -> bool {
    LEFT_CONDEMNED.swap(false, Ordering::Relaxed)
}

impl Drop for Affiliation {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Ordering::Relaxed);
        self.0.left();
        // Exactly one admission waiter per freed slot: `notify_one` hands
        // the capacity to a single parked request, where waking them all
        // would stampede `admit` on every release.
        self.0.freed.notify_one();
        // The last request out of a retiring isolate is what lets it free.
        // Freeing here would drop a V8 isolate inside whatever turn dropped
        // this affiliation, so the pool's maintenance task does it.
        if self.0.is_retiring() {
            if let Some(reclaim) = &self.0.reclaim {
                reclaim.notify_one();
            }
        }
    }
}

/// A cell's claim on the isolate that holds its realm.
///
/// The counterpart of [`Affiliation`], and the difference between them is
/// the whole reason both exist: an affiliation lasts one request, a
/// residency lasts until the cell is evicted or moves node.
pub struct Residency {
    slot: Arc<Slot>,
    max_cells: usize,
    adopted: bool,
}

impl Residency {
    pub fn slot(&self) -> &Arc<Slot> {
        &self.slot
    }

    /// Open a reserved cell's storage and return its residency with its alarm snapshot.
    /// Collection follows the last completed adoption, because reservation
    /// order can differ from the order in which activation futures resume.
    ///
    /// Without `wait`, a long turn of another cell gives `None`: nothing has run, and
    /// the place is free again.
    pub(crate) async fn adopt(
        mut self,
        cell: &str,
        storage: js::CellStorage<'_>,
        wait: bool,
    ) -> Result<Option<(Self, celld_logic::wake::AlarmSnapshot)>> {
        anyhow::ensure!(!self.adopted, "cell residency already adopted");
        let slot = self.slot.clone();
        let start = |worker: &mut js::Worker| -> Result<celld_logic::wake::AlarmSnapshot> {
            let alarm = worker.own_cell(cell, Some(storage))?;
            // There is no await between adoption and accounting. Cancellation
            // before this turn drops only the reservation; afterward the
            // residency owns both counters, including on an error unwind.
            self.adopted = true;
            let adopted = slot.adopted_cells.fetch_add(1, Ordering::Relaxed) + 1;
            debug_assert!(adopted <= self.max_cells);
            if adopted == self.max_cells {
                worker.settle_heap();
            }
            Ok(alarm)
        };
        let alarm = match wait {
            true => Some(slot.turn_cell(cell, start).await),
            false => slot.turn_unless_busy(cell, start).await,
        }
        .transpose()?;
        Ok(alarm.map(|alarm| (self, alarm)))
    }
}

impl Drop for Residency {
    fn drop(&mut self) {
        if self.adopted {
            self.slot.adopted_cells.fetch_sub(1, Ordering::Relaxed);
        }
        self.slot.cells.fetch_sub(1, Ordering::Relaxed);
        self.slot.left();
    }
}

type Build = Box<dyn Fn() -> Result<js::Worker> + Send + Sync>;

pub struct Pool {
    slots: RwLock<Vec<Arc<Slot>>>,
    limits: PoolLimits,
    build: Build,
    freed: Arc<tokio::sync::Notify>,
    /// Rung by a condemnation and by the last request out of a retiring
    /// isolate. See [`Pool::reclaim_bell`].
    reclaim: Arc<tokio::sync::Notify>,
    admission_wait: std::time::Duration,
    /// The whole pool belongs to a superseded generation. An isolate grown
    /// after this is set starts out retiring: a placement that snapshotted
    /// the old generation just before the flip can still land, but nothing
    /// it builds outlives the work it was built for.
    retired: AtomicBool,
    /// Keeps admission and cell placement from racing isolate retirement.
    /// Stateless admission takes a shared guard, while maintenance and cell
    /// placement take the exclusive guard.
    maintenance: RwLock<()>,
}

impl Pool {
    pub fn new(limits: PoolLimits, admission_wait: std::time::Duration, build: Build) -> Self {
        Pool {
            slots: RwLock::new(Vec::new()),
            limits,
            build,
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: Arc::new(tokio::sync::Notify::new()),
            admission_wait,
            retired: AtomicBool::new(false),
            maintenance: RwLock::new(()),
        }
    }

    fn load(&self) -> PoolLoad {
        let slots = self.slots.read().expect("pool poisoned");
        PoolLoad {
            isolates: slots.iter().map(|s| s.observe()).collect(),
            limits: self.limits,
            short_of_memory: false,
        }
    }

    pub fn len(&self) -> usize {
        self.slots.read().expect("pool poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, id: IsolateId) -> Arc<Slot> {
        self.slots.read().expect("pool poisoned")[id].clone()
    }

    /// Build an isolate and admit it to the pool.
    ///
    /// The isolate is constructed before the lock is taken: loading a script
    /// runs JS and can take milliseconds, and holding the pool lock across it
    /// would stall every other placement on the node.
    /// Build an isolate, unless a capped pool reached `cap` while this one
    /// was being built. Cell placement passes no cap because node memory is
    /// bounded before placement and its per-isolate limit must remain exact.
    ///
    /// `cap` is re-checked under the write lock because admission decides
    /// against a snapshot it does not hold. Without the re-check every
    /// request that saw the same pre-growth snapshot grows, so a cap of two
    /// produced sixteen isolates under load — the breach scaled with offered
    /// concurrency, and the configured limit was met only when serialised.
    fn grow(&self, cap: Option<usize>) -> Result<Arc<Slot>> {
        let worker = (self.build)()?;
        let heap = worker.heap_gauge();
        let mut slots = self.slots.write().expect("pool poisoned");
        let live = slots.iter().filter(|slot| !slot.is_retiring()).count();
        if cap.is_some_and(|cap| live >= cap) {
            if let Some(slot) = slots.iter().find(|slot| !slot.is_retiring()) {
                return Ok(slot.clone());
            }
        }
        // A freed slot has no worker, work, affiliations, or cells. Reuse its
        // stable index so placement scans scale with the current pool rather
        // than with every isolate created during the process lifetime.
        let reusable = slots.iter().position(|slot| slot.is_reusable());
        let id = reusable.unwrap_or(slots.len());
        let heap_id = next_heap_id();
        let slot = Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id,
            heap_id,
            worker: tokio::sync::Mutex::new(Some(worker)),
            turn_scheduler: TurnScheduler::default(),
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            turn_began_ms: AtomicU64::new(0),
            requests: AtomicUsize::new(0),
            freed: self.freed.clone(),
            reclaim: Some(self.reclaim.clone()),
            unfreed: OnceLock::new(),
            when_full: OnceLock::new(),
            loaded_worker: false,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            retiring: AtomicBool::new(self.retired.load(Ordering::Relaxed)),
            condemned: AtomicBool::new(false),
            heap,
            #[cfg(celld_internal_tests)]
            turn_observations: Mutex::new(Vec::new()),
        });
        if let Some(id) = reusable {
            slots[id] = slot.clone();
        } else {
            slots.push(slot.clone());
        }
        tracing::info!(isolate = %heap_id, slot = id, total = slots.len(), "isolate started");
        Ok(slot)
    }

    fn resolve(&self, placement: Placement, cap: Option<usize>) -> Result<Arc<Slot>> {
        match placement {
            Placement::Existing(id) => Ok(self.get(id)),
            Placement::Grow => self.grow(cap),
        }
    }

    /// Build one isolate up front.
    ///
    /// The pool is otherwise lazy, and an idle node holding no isolates is the
    /// point. But the first isolate is built at startup for two reasons that
    /// laziness cannot serve: a node whose script does not load must fail
    /// *then*, not once per request forever after; and compiling the script
    /// inside the first request adds its whole cost to that request's latency,
    /// which a startup probe reads as a node that never came up.
    pub fn warm(&self) -> Result<()> {
        self.grow(Some(self.limits.max_stateless))?;
        Ok(())
    }

    /// Take a stateless request, or refuse it.
    ///
    /// One call against one snapshot: admission and placement are the same
    /// decision, so the node cannot admit a request it then fails to place.
    pub fn admit(&self, shedding: bool) -> Result<Affiliation, AdmitError> {
        // A configured request ceiling must remain exact under concurrent
        // admission, so serialize the check and reservation only in that
        // mode. The default unbounded path keeps concurrent shared access.
        if self.limits.max_requests.is_some() {
            let _maintenance = self.maintenance.write().expect("pool poisoned");
            self.admit_locked(shedding)
        } else {
            let _maintenance = self.maintenance.read().expect("pool poisoned");
            self.admit_locked(shedding)
        }
    }

    fn admit_locked(&self, shedding: bool) -> Result<Affiliation, AdmitError> {
        let placement = celld_logic::isolate::admit(&self.load(), shedding)?;
        self.resolve(placement, Some(self.limits.max_stateless))
            .map(|slot| slot.affiliate())
            .map_err(AdmitError::Build)
    }

    /// [`admit`](Self::admit), except a request that finds the node full
    /// waits — bounded — for a slot instead of being refused at once.
    ///
    /// The wait is the middle gear between "admit" and "refuse". At
    /// overload the parse-and-503 path costs about half a served request,
    /// so a node refusing 200k times a second spends its cores saying no.
    /// A parked waiter costs nothing until an `Affiliation` drop hands it
    /// the slot, and the excess load queues in kernel socket buffers
    /// behind connections nobody is reading. `NodePressured` still
    /// refuses at once: pressure means give resources back, not hold
    /// callers.
    pub async fn admit_or_wait(&self, shedding: bool) -> Result<Affiliation, AdmitError> {
        wait_for_ended_isolates().await;
        let deadline_ms =
            crate::asyncrt::mono_ms().saturating_add(self.admission_wait.as_millis() as u64);
        loop {
            // Armed before the check: a slot freed between a failed admit
            // and the park would otherwise be a lost wakeup.
            let freed = self.freed.notified();
            match self.admit(shedding) {
                Err(AdmitError::Refused(Refusal::NodeFull)) => {
                    tokio::pin!(freed);
                    // A freed slot before the deadline: both arms end the
                    // wait, so declaring the order costs nothing and makes
                    // the branch replayable. Priority to the wakeup, because
                    // a slot that freed in the same instant the deadline
                    // expired is a slot the caller can have.
                    crate::asyncrt::select_biased! {
                        "a slot freed in the same instant as the deadline goes to the caller";
                        _ = &mut freed => {},
                        _ = crate::asyncrt::sleep_until(deadline_ms) => {
                            return Err(AdmitError::Refused(Refusal::NodeFull));
                        }
                    }
                }
                other => return other,
            }
        }
    }

    /// Give a cell a home, building an isolate if every one is full.
    ///
    /// The counterpart of [`admit`](Self::admit) and deliberately the same
    /// shape: one call against one snapshot. It cannot refuse — by the time
    /// a cell needs a realm, ownership has already agreed the node serves
    /// it, so `celld_logic::isolate::place_cell` always answers.
    ///
    /// An isolate in a long turn is passed over as one with a crowded heap is. A cell
    /// that starts there waits for the end of a statement that can take minutes, and its
    /// callers give up after 15 seconds. So the node has one more isolate for a time.
    pub fn place_cell(&self) -> Result<Residency> {
        let _maintenance = self.maintenance.write().expect("pool poisoned");
        let mut load = self.load();
        load.short_of_memory = crate::ownership_store::node_is_shedding();
        for (isolate, slot) in
            (load.isolates.iter_mut()).zip(&*self.slots.read().expect("pool poisoned"))
        {
            isolate.heap_crowded |= slot.in_long_turn();
        }
        let placement = celld_logic::isolate::place_cell(&load);
        // Cell isolates have no arbitrary total cap. The resident-cell and
        // RSS limits bound node memory before placement. The lock keeps this
        // reservation exact and prevents maintenance from retiring the slot.
        Ok(self.resolve(placement, None)?.house(self.limits.max_cells))
    }

    /// One maintenance pass: give back an isolate the pool no longer needs,
    /// and free whatever has finished draining.
    ///
    /// Without this the pool only grows. A burst takes it to `max_stateless`
    /// and every one of those V8 heaps is held for the life of the process,
    /// which is the whole reason `celld_logic::isolate::retire` exists —
    /// and, until this existed, the reason it was dead code hiding a leak.
    ///
    /// Retire at most one isolate, and keep the last one. Stateless pools use
    /// this paced maintenance so a quiet interval does not discard every warm
    /// compiled Worker. A node that sheds needs the heap more than the next
    /// request needs a warm start, so it gives the last one back too.
    pub fn reap(&self, shedding: bool) {
        // Maintenance runs on a Tokio worker. Skip this pass when a blocking
        // cell start is compiling an isolate instead of blocking the worker.
        let Ok(_maintenance) = self.maintenance.try_write() else {
            return;
        };
        self.retire_one(usize::from(!shedding));
        self.free_retired();
    }

    /// The bell a maintenance task awaits to call
    /// [`free_drained`](Self::free_drained) between reap ticks.
    pub(crate) fn reclaim_bell(&self) -> Arc<tokio::sync::Notify> {
        self.reclaim.clone()
    }

    /// Free every retiring isolate that has drained, and retire nothing.
    /// Returns `false` when admission or cell placement holds the pool, so
    /// the caller retries rather than let the heap wait for the next reap.
    ///
    /// The guard is the one `reap` takes, for the same race: an admission
    /// that snapshotted this slot before it began retiring can still
    /// affiliate to it, and `may_free` only sees that request once the
    /// admission has released the guard.
    pub(crate) fn free_drained(&self) -> bool {
        let Ok(_maintenance) = self.maintenance.try_write() else {
            return false;
        };
        self.free_retired();
        true
    }

    /// Retire every empty isolate. Cell pools use this after eviction because
    /// an empty cell heap carries no warm request capacity worth preserving.
    /// Returns whether a heap went.
    pub fn reap_empty(&self) -> bool {
        let Ok(_maintenance) = self.maintenance.try_write() else {
            tracing::debug!(
                event = "isolate_reap_skipped",
                "a cell start holds the pool; empty isolates wait for the next pass"
            );
            return false;
        };
        while self.retire_one(0) {}
        self.free_retired()
    }

    /// Retire every isolate, housed or not: the pool belongs to a superseded
    /// application generation and must take no new work. Stateless slots
    /// free as their affiliations drop; a slot hosting cells frees once the
    /// last of them has moved to a newer generation, which `may_free`
    /// enforces by refusing a housed isolate.
    pub fn retire_all(&self) {
        let _maintenance = self.maintenance.write().expect("pool poisoned");
        self.retired.store(true, Ordering::Relaxed);
        for slot in self.slots.read().expect("pool poisoned").iter() {
            if !slot.retiring.swap(true, Ordering::Relaxed) {
                tracing::info!(isolate = %slot.heap_id, slot = slot.id, "isolate retiring");
            }
        }
        self.free_retired();
    }

    /// The isolates that need a turn to collect for their buffers, with how many bytes.
    /// One in a long turn is left out: nobody waits for it.
    pub(crate) fn wait_to_collect(&self) -> Vec<(usize, Arc<Slot>)> {
        let now_us = crate::asyncrt::mono_us();
        let slots = self.slots.read().expect("pool poisoned");
        let waiting = slots.iter().filter_map(|slot| {
            let bytes = slot.heap.as_ref()?.buffers.waiting(now_us)?;
            (!slot.in_long_turn()).then(|| (bytes, slot.clone()))
        });
        waiting.collect()
    }

    /// The isolates over the limit of one isolate, with what they hold.
    pub(crate) fn over_their_limit(&self) -> Vec<(usize, Arc<Slot>)> {
        let slots = self.slots.read().expect("pool poisoned");
        let over = slots.iter().filter_map(|slot| {
            let heap = slot.heap.as_ref()?;
            heap.over_its_limit().then(|| (heap.held(), slot.clone()))
        });
        over.collect()
    }

    /// The isolates that house a cell.
    pub(crate) fn housing(&self) -> Vec<Arc<Slot>> {
        let slots = self.slots.read().expect("pool poisoned");
        let housing = slots.iter().filter(|slot| slot.observe().cells > 0);
        housing.cloned().collect()
    }

    /// Whether every isolate this pool ever built has been freed. True for a
    /// pool that never grew, so a generation whose scripts took no traffic
    /// drains at once.
    pub fn is_drained(&self) -> bool {
        self.slots
            .read()
            .expect("pool poisoned")
            .iter()
            .all(|slot| slot.worker.try_lock().is_ok_and(|worker| worker.is_none()))
    }

    fn retire_one(&self, keep_live: usize) -> bool {
        let Some(id) = celld_logic::isolate::retire(&self.load(), keep_live) else {
            return false;
        };
        let slot = self.get(id);
        if !slot.retiring.swap(true, Ordering::Relaxed) {
            tracing::info!(isolate = %slot.heap_id, slot = id, "isolate retiring");
        }
        true
    }

    /// Returns whether a heap went.
    fn free_retired(&self) -> bool {
        let mut freed = false;
        // A retiring isolate takes no new work, so once its counters reach
        // zero nothing can enter it again and its heap can go. `try_lock`
        // rather than blocking: if a turn holds it, it is not drained and
        // this pass has nothing to do.
        for slot in self.slots.read().expect("pool poisoned").iter() {
            if !celld_logic::isolate::may_free(&slot.observe()) {
                continue;
            }
            let Ok(mut worker) = slot.worker.try_lock() else {
                continue;
            };
            if worker.take().is_some() {
                freed = true;
                tracing::info!(isolate = %slot.heap_id, slot = slot.id, "isolate freed");
            }
        }
        freed
    }

    /// The condemned isolates that still house a cell.
    pub(crate) fn condemned_heaps(&self) -> Vec<HeapId> {
        self.slots
            .read()
            .expect("pool poisoned")
            .iter()
            .filter(|slot| {
                slot.condemned.load(Ordering::Relaxed) && slot.cells.load(Ordering::Relaxed) > 0
            })
            .map(|slot| slot.heap_id)
            .collect()
    }

    /// Return the current live-isolate count.
    pub fn live(&self) -> usize {
        self.slots
            .read()
            .expect("pool poisoned")
            .iter()
            .filter(|slot| !slot.is_retiring())
            .count()
    }

    /// The requests that live in the isolates of this pool.
    pub(crate) fn requests(&self) -> usize {
        let slots = self.slots.read().expect("pool poisoned");
        slots.iter().map(|slot| slot.observe().requests).sum()
    }

    /// What the pool holds right now, for `/state`.
    ///
    /// The count an operator of a hibernation-heavy node needs and could
    /// not get: a dormant cell keeps about 160 KB more than its own records
    /// explain (GCE, 2026-09-03), and the one O(cells) structure
    /// that fits is the isolate. `live_empty` is what `reap_empty` retires
    /// on its next pass and `retiring` is what `may_free` still refuses, so
    /// either staying positive across passes names the leak.
    pub fn census(&self) -> PoolCensus {
        let mut census = PoolCensus::default();
        for slot in self.slots.read().expect("pool poisoned").iter() {
            let load = slot.observe();
            census.cells += load.cells;
            census.requests += load.requests;
            census.turns += load.turns;
            // A heap is gone once its worker was taken. A worker a turn
            // holds right now is installed, so a failed `try_lock` counts
            // as a heap and never as freed; its size is unknown this pass.
            // Holding the guard is the permit a turn holds, which is what
            // makes the V8 lock inside `heap_bytes` uncontended.
            match slot.worker.try_lock() {
                Ok(worker) if worker.is_none() => {
                    census.freed += 1;
                    continue;
                }
                Ok(worker) => {
                    if let Some(heap) = worker.as_ref().and_then(js::Worker::heap_bytes) {
                        census.heap_bytes += heap.physical;
                        census.external_bytes += heap.external;
                    }
                }
                Err(_) => {}
            }
            if let Some(heap) = &slot.heap {
                census.over_memory += usize::from(heap.over_memory());
                census.buffer_collections += heap.buffers.collections();
            }
            if load.retiring {
                census.retiring += 1;
            } else {
                census.live += 1;
                if load.cells == 0 {
                    census.live_empty += 1;
                }
            }
        }
        census
    }
}

/// The property the whole design rests on: an isolate and everything hanging
/// off it can be reached from any tokio worker. This is what `v8::Locker` and
/// `Send` Globals buy (denoland/rusty_v8#2044, #2045); without them
/// `js::Worker` would not be `Send` and the pool could not exist.
///
/// A compile-time check rather than a comment, because losing it would show
/// up as a confusing error somewhere far away.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Pool>();
    assert_send_sync::<Slot>();
    assert_send_sync::<Affiliation>();
};

#[cfg(test)]
mod worker_tests {
    use super::*;

    /// Long turns hold every permit, and another turn waits. The first of them
    /// that ends lets it run, whichever kind it is.
    #[test]
    fn a_waiting_turn_takes_the_first_permit_of_either_kind() {
        crate::asyncrt::unit_test_runtime().block_on(async {
            for worker_ends in [true, false] {
                let turns: &'static RunningTurns = Box::leak(Box::new(RunningTurns::new(1, 1)));
                let on_worker = turns.acquire().await;
                let beyond = turns.acquire().await;
                assert!(!on_worker.beyond && beyond.beyond);

                let mut waiting = Box::pin(turns.acquire());
                let stalled = std::time::Duration::from_millis(2 * RunningTurns::STALL_MS);
                assert!(crate::asyncrt::timeout(stalled, &mut waiting)
                    .await
                    .is_err());
                let _runs_on = if worker_ends {
                    drop(on_worker);
                    beyond
                } else {
                    drop(beyond);
                    on_worker
                };
                let turn = crate::asyncrt::timeout(stalled, waiting).await;
                let turn = turn.expect("the turn did not take the free permit");
                assert_eq!(turn.beyond, !worker_ends);
            }
        });
    }

    #[test]
    fn a_node_of_any_size_keeps_a_worker_out_of_its_turns() {
        for turns in [1, 2, 64] {
            for workers in [host_workers(None, turns), host_workers(Some(turns), 8)] {
                assert_eq!(running_turns(workers), turns);
                assert!(workers > turns);
            }
        }
    }
}

#[cfg(test)]
mod turn_scheduler_tests {
    use super::*;
    use futures_util::FutureExt;

    #[test]
    fn a_waiter_dropped_around_its_grant_does_not_keep_the_turn() {
        for granted in [false, true] {
            let scheduler = TurnScheduler::default();
            let running = scheduler.acquire(TurnLane::Stateless).now_or_never();
            let mut dropped = Box::pin(scheduler.acquire(TurnLane::Cell("a".into())));
            let mut next = Box::pin(scheduler.acquire(TurnLane::Cell("b".into())));
            assert!((&mut dropped).now_or_never().is_none());
            assert!((&mut next).now_or_never().is_none());
            if granted {
                // The turn goes to "a", which is never polled again.
                drop(running);
                drop(dropped);
            } else {
                drop(dropped);
                drop(running);
            }
            let permit = next.now_or_never();
            assert!(permit.is_some(), "granted before the drop: {granted}");
            drop(permit);
            assert!(scheduler
                .acquire(TurnLane::Stateless)
                .now_or_never()
                .is_some());
        }
    }
}

#[cfg(test)]
mod reap_tests {
    use super::*;

    fn worker() -> Result<js::Worker> {
        worker_that_holds("")
    }

    fn worker_that_holds(held: &str) -> Result<js::Worker> {
        js::Worker::load_config(Arc::new(js::WorkerConfig::new(js::WorkerConfigOptions {
            src: format!(
                "globalThis.held = [{held}];
                 export default {{ fetch() {{ return new Response('ok'); }} }};"
            ),
            script_name: "reap".into(),
            do_classes: Vec::new(),
            bindings: Vec::new(),
            r2_bindings: Vec::new(),
            d1_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: String::new(),
            modules: Vec::new(),
            compat: js::Compat::default(),
        })))
    }

    /// The buffers are outside of the heap that V8 limits, and `/state` tells of them.
    #[test]
    fn an_isolate_over_its_memory_is_counted_and_kept() {
        let runtime = crate::asyncrt::unit_test_runtime();
        crate::runtime::init_engine();
        runtime.block_on(async {
            for (held, over) in [("", 0), ("new ArrayBuffer(200 << 20)", 1)] {
                let limits = PoolLimits {
                    grow_at: 2,
                    shrink_under: 1,
                    max_stateless: 4,
                    max_requests: None,
                    max_cells: 32,
                    cells_apart: 0,
                };
                let cycle = std::time::Duration::from_millis(10);
                let build = Box::new(move || worker_that_holds(held));
                let pool = Pool::new(limits, cycle, build);
                let _home = pool.place_cell().unwrap();
                let slot = pool.housing().remove(0);
                for _ in 0..2 {
                    slot.turn_unless_freed(|_| ()).await.unwrap();
                }
                let census = pool.census();
                assert_eq!((census.over_memory, census.live), (over, 1), "{held:?}");
                assert!(!slot.observe().heap_crowded, "placement goes on as before");
            }
        });
    }

    /// V8 gets a GiB of room for one allocation, and has to give it back.
    #[test]
    fn an_isolate_in_its_reserve_keeps_no_more_room() {
        let runtime = crate::asyncrt::unit_test_runtime();
        crate::runtime::init_engine();
        runtime.block_on(async {
            for held in [
                "new Array(20e6).fill(0)",
                "Array.from({ length: 3.5e6 }, (_, n) => ({ n }))",
                "JSON.parse('[' + '[1,2],'.repeat(2e6) + '1]')",
            ] {
                let worker =
                    worker_that_holds(held).unwrap_or_else(|error| panic!("{held}: {error}"));
                let slot = Slot::loaded_worker(worker);
                slot.turn(|_| ()).await;
                let (limit, now) = slot.turn(|worker| worker.heap_limits()).await;
                assert!(now > limit, "{held} fits below the limit: {now}");
                assert!(now < 3 * limit, "{held}: {now} of {limit}");
            }
        });
    }

    #[test]
    fn a_worker_that_fills_the_heap_at_its_start_does_not_load() {
        crate::runtime::init_engine();
        for held in [
            "(() => { for (const kept = []; ;) kept.push({ n: kept.length }); })()",
            "new Array(60e6).fill(1.5)",
        ] {
            let error = worker_that_holds(held).err().expect("it does not load");
            assert_eq!(
                error.to_string(),
                "Script startup exceeded memory limits.",
                "{held}"
            );
        }
    }

    #[test]
    fn a_quiet_pool_keeps_its_last_isolate_until_the_node_needs_the_memory() {
        let runtime = crate::asyncrt::unit_test_runtime();
        crate::runtime::init_engine();
        runtime.block_on(async {
            let limits = PoolLimits {
                grow_at: 2,
                shrink_under: 1,
                max_stateless: 4,
                max_requests: None,
                max_cells: 32,
                cells_apart: 0,
            };
            let pool = Pool::new(
                limits,
                std::time::Duration::from_millis(10),
                Box::new(worker),
            );
            pool.warm().expect("the first isolate");
            pool.warm().expect("the second isolate");
            assert_eq!(pool.live(), 2);
            for _ in 0..3 {
                pool.reap(false);
                assert_eq!(pool.live(), 1);
            }
            pool.reap(true);
            assert_eq!(pool.live(), 0);
        });
    }

    #[test]
    fn a_turn_without_a_cell_passes_over_an_isolate_that_was_freed() {
        let runtime = crate::asyncrt::unit_test_runtime();
        crate::runtime::init_engine();
        runtime.block_on(async {
            let limits = PoolLimits {
                grow_at: 2,
                shrink_under: 1,
                max_stateless: 4,
                max_requests: None,
                max_cells: 32,
                cells_apart: 0,
            };
            let pool = Pool::new(
                limits,
                std::time::Duration::from_millis(10),
                Box::new(worker),
            );
            let home = pool.place_cell().unwrap();
            let slots = pool.housing();
            let look = slots[0].turn_unless_freed(|worker| worker.page_caches());
            assert!(look.await.is_some());
            pool.reap_empty();
            let look = slots[0].turn_unless_freed(|worker| worker.page_caches());
            assert!(look.await.is_some(), "the cell keeps its isolate");
            drop(home);
            pool.reap_empty();
            assert!(pool.is_drained());
            let release = slots[0].turn_unless_freed(|worker| worker.release_idle_page_caches(1));
            assert!(release.await.is_none());
        });
    }
}
