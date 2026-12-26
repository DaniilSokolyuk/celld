// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The HTTP stream registry: request and response bodies that cross the host
//! boundary by id rather than by value. Engine-neutral; `crate::js`
//! re-exports every item at its old path.
use crate::asyncrt;
use crate::engine_api::HttpChunkStream;
use crate::engine_api::HttpResponse;
use crate::engine_api::HttpResponseWebSocket;
use crate::engine_api::RequestBody;
use anyhow::Result;
use futures_util::StreamExt as _;
use std::collections::HashMap;
use std::pin::Pin;
#[cfg(all(test, celld_internal_tests))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

// Keep IDs process-global. A counter in each Domain could reuse an ID from a
// closed Domain, so a stale caller could read an unrelated new stream.
pub(crate) static NEXT_HTTP_STREAM_ID: AtomicU64 = AtomicU64::new(1);
/// What `__http_stream_read` resolves with at end of stream.
///
/// The reader identifies the end by type, not by value. A chunk always
/// resolves as a `Uint8Array`, therefore body bytes can never look like
/// this marker. The value stays distinctive, so a reader that does compare
/// the value cannot match a plausible body.
pub(crate) const HTTP_STREAM_DONE: &str = "__celld_http_stream_end__";
pub(crate) const HTTP_STREAM_IDLE_TIMEOUT_MS: u64 = 60_000;
pub(crate) const HTTP_STREAM_REGISTRATION_CLOSED: &str = "the HTTP stream service is closed";
const RESPONSE_STREAM_CONSUMER_CANCELED: &str = "response stream consumer canceled";
const RESPONSE_STREAM_CLOSE_IN_PROGRESS: &str = "response stream close is already in progress";
pub(crate) enum HttpStreamSource {
    Receiver(tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>),
    Stream(HttpChunkStream),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum HttpStreamTerminationReason {
    Live = 0,
    Finished = 1,
    Cancelled = 2,
    Expired = 3,
    /// The sender of a request body ended before the body did.
    Cut = 4,
}

impl HttpStreamTerminationReason {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Live,
            1 => Self::Finished,
            2 => Self::Cancelled,
            3 => Self::Expired,
            4 => Self::Cut,
            _ => unreachable!("invalid HTTP stream termination reason {value}"),
        }
    }
}

pub(crate) struct HttpStreamTermination {
    reason: AtomicU8,
    waiter: futures_util::task::AtomicWaker,
}

impl HttpStreamTermination {
    fn new() -> Self {
        Self {
            reason: AtomicU8::new(HttpStreamTerminationReason::Live as u8),
            waiter: futures_util::task::AtomicWaker::new(),
        }
    }

    pub(crate) fn reason(&self) -> HttpStreamTerminationReason {
        HttpStreamTerminationReason::from_u8(self.reason.load(Ordering::Acquire))
    }

    /// Commit the reason while the registry lock still linearizes removal.
    /// Waking is a separate operation because a waker can run arbitrary code.
    fn commit(&self, reason: HttpStreamTerminationReason) {
        let _ = self.reason.compare_exchange(
            HttpStreamTerminationReason::Live as u8,
            reason as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(crate) fn poll_reason(
        &self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<HttpStreamTerminationReason> {
        let reason = self.reason();
        if reason != HttpStreamTerminationReason::Live {
            return std::task::Poll::Ready(reason);
        }
        self.waiter.register(context.waker());
        let reason = self.reason();
        if reason == HttpStreamTerminationReason::Live {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(reason)
        }
    }

    fn take_waiter(&self) -> Option<std::task::Waker> {
        self.waiter.take()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HttpSourceLeaseMode {
    Pull,
    Transfer,
}

enum HttpStreamSourceSlot {
    Available(HttpStreamSource),
    Leased {
        token: u64,
        mode: HttpSourceLeaseMode,
    },
}

pub(crate) struct HttpStreamEntry {
    generation: u64,
    deadline_ms: u64,
    source: HttpStreamSourceSlot,
    pub(crate) termination: Arc<HttpStreamTermination>,
    /// Request contexts that can still read this source. A dispatch guard can
    /// reclaim the entry only while this is zero.
    owners: usize,
    active_writes: usize,
    active_closes: usize,
    closing: bool,
}

pub(crate) struct ResponseStreamWriter {
    writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    finished: tokio::sync::watch::Sender<bool>,
}

impl HttpStreamEntry {
    pub(crate) fn new(generation: u64, deadline_ms: u64, source: HttpStreamSource) -> Self {
        Self {
            generation,
            deadline_ms,
            source: HttpStreamSourceSlot::Available(source),
            termination: Arc::new(HttpStreamTermination::new()),
            owners: 0,
            active_writes: 0,
            active_closes: 0,
            closing: false,
        }
    }

    fn is_expiry_eligible(&self) -> bool {
        matches!(self.source, HttpStreamSourceSlot::Available(_))
            && self.owners == 0
            && self.active_writes == 0
            && self.active_closes == 0
    }

    fn is_due(&self, now_ms: u64) -> bool {
        self.is_expiry_eligible() && now_ms >= self.deadline_ms
    }
}

impl ResponseStreamWriter {
    pub(crate) fn new(
        writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
        finished: tokio::sync::watch::Sender<bool>,
    ) -> Self {
        Self { writer, finished }
    }
}

type ResponseStreamCloseWatch = (
    tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    tokio::sync::watch::Receiver<bool>,
);

pub(crate) struct HttpStreamState {
    closed: bool,
    next_generation: u64,
    next_token: u64,
    sweeper_running: bool,
    pub(crate) sources: HashMap<u64, HttpStreamEntry>,
    pub(crate) response_writers: HashMap<u64, ResponseStreamWriter>,
    #[cfg(all(test, celld_internal_tests))]
    sweeper_starts: u64,
    #[cfg(all(test, celld_internal_tests))]
    sweeper_active: usize,
    #[cfg(all(test, celld_internal_tests))]
    sweeper_exit_gate: Option<Arc<HttpSweeperExitGate>>,
    #[cfg(all(test, celld_internal_tests))]
    pull_completion_gate: Option<HttpPullCompletionGate>,
}

pub(crate) struct HttpStreamService {
    pub(crate) state: std::sync::Mutex<HttpStreamState>,
    sweeper_notify: Arc<tokio::sync::Notify>,
    owner: OnceLock<asyncrt::DomainToken>,
    /// The bodies that an `AbortSignal` can still end, by the id of their stream.
    abortable: std::sync::Mutex<HashMap<u64, Arc<AbortableBody>>>,
    #[cfg(all(test, celld_internal_tests))]
    registration_clock_reads: AtomicU64,
}

#[cfg(all(test, celld_internal_tests))]
struct HttpPullCompletionGate {
    stream_id: u64,
    reached: std::sync::mpsc::SyncSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[cfg(all(test, celld_internal_tests))]
impl HttpPullCompletionGate {
    fn pause(self) {
        if self.reached.send(()).is_ok() {
            let _ = self.release.recv();
        }
    }
}

#[cfg(all(test, celld_internal_tests))]
pub(crate) struct HttpSweeperExitGate {
    pub(crate) reached: AtomicBool,
    released: AtomicBool,
    waiter: futures_util::task::AtomicWaker,
}

#[cfg(all(test, celld_internal_tests))]
impl HttpSweeperExitGate {
    fn new() -> Self {
        Self {
            reached: AtomicBool::new(false),
            released: AtomicBool::new(false),
            waiter: futures_util::task::AtomicWaker::new(),
        }
    }

    async fn wait(self: Arc<Self>) {
        self.reached.store(true, Ordering::Release);
        futures_util::future::poll_fn(|context| {
            if self.released.load(Ordering::Acquire) {
                return std::task::Poll::Ready(());
            }
            self.waiter.register(context.waker());
            if self.released.load(Ordering::Acquire) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }

    pub(crate) fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.waiter.wake();
    }
}

#[cfg(all(test, celld_internal_tests))]
struct HttpSweeperRunGuard {
    service: Weak<HttpStreamService>,
}

struct HttpSweeperOwnerGuard {
    service: Weak<HttpStreamService>,
    armed: bool,
}

impl HttpSweeperOwnerGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for HttpSweeperOwnerGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Some(service) = self.service.upgrade() {
                service.owner_lost();
            }
        }
    }
}

#[cfg(all(test, celld_internal_tests))]
impl Drop for HttpSweeperRunGuard {
    fn drop(&mut self) {
        if let Some(service) = self.service.upgrade() {
            let mut state = service.state.lock().unwrap();
            state.sweeper_active = state.sweeper_active.saturating_sub(1);
        }
    }
}

#[derive(Default)]
struct HttpStreamDrain {
    sources: Vec<(u64, HttpStreamEntry)>,
    detached_sources: Vec<(u64, HttpStreamSource)>,
    response_writers: Vec<(u64, ResponseStreamWriter)>,
}

impl HttpStreamDrain {
    fn dispose(mut self, propagate_panic: bool) {
        // A source destructor can panic. HashMap drain order can change across
        // processes, so ID order makes wakes and the retained panic replayable.
        self.sources.sort_unstable_by_key(|(id, _)| *id);
        self.detached_sources.sort_unstable_by_key(|(id, _)| *id);
        self.response_writers.sort_unstable_by_key(|(id, _)| *id);
        let mut first_panic = None;
        for (_, source) in self.sources {
            if let Some(waiter) = source.termination.take_waiter() {
                let wake = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    waiter.wake_by_ref();
                }));
                if wake.is_err() {
                    // A waker destructor can also panic. Preserve the wake
                    // failure and leak this exceptional handle so cleanup can
                    // continue without a double panic.
                    std::mem::forget(waiter);
                } else {
                    let drop_waiter =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter)));
                    retain_first_http_cleanup_panic(&mut first_panic, drop_waiter);
                }
                retain_first_http_cleanup_panic(&mut first_panic, wake);
            }
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(source)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        for (_, source) in self.detached_sources {
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(source)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        for (_, writer) in self.response_writers {
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(writer)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        if let Some(payload) = first_panic {
            if propagate_panic {
                std::panic::resume_unwind(payload);
            }
            std::mem::forget(payload);
        }
    }

    fn dispose_propagating(self) {
        self.dispose(true);
    }

    fn dispose_suppressing(self) {
        self.dispose(false);
    }
}

pub(crate) fn retain_first_http_cleanup_panic(
    first: &mut Option<Box<dyn std::any::Any + Send>>,
    result: std::thread::Result<()>,
) {
    if let Err(payload) = result {
        if first.is_none() {
            *first = Some(payload);
        } else {
            // The payload is opaque, and its destructor can panic while the
            // first cleanup failure is already retained.
            std::mem::forget(payload);
        }
    }
}

fn dispose_http_waiter_suppressing(waiter: Option<std::task::Waker>) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter))) {
        std::mem::forget(payload);
    }
}

fn run_http_cleanup_from_drop(cleanup: impl FnOnce()) {
    let already_panicking = std::thread::panicking();
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cleanup)) {
        if already_panicking {
            // A cleanup panic cannot replace the panic that already owns this
            // unwind. The opaque payload is leaked because its destructor can
            // also panic.
            std::mem::forget(payload);
        } else {
            std::panic::resume_unwind(payload);
        }
    }
}

fn dispose_http_completion(waiter: Option<std::task::Waker>, drain: HttpStreamDrain) {
    let already_panicking = std::thread::panicking();
    let mut first_panic = None;
    retain_first_http_cleanup_panic(
        &mut first_panic,
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter))),
    );
    retain_first_http_cleanup_panic(
        &mut first_panic,
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drain.dispose_propagating())),
    );
    if let Some(payload) = first_panic {
        if already_panicking {
            std::mem::forget(payload);
        } else {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Default for HttpStreamState {
    fn default() -> Self {
        Self {
            closed: false,
            next_generation: 1,
            next_token: 1,
            sweeper_running: false,
            sources: HashMap::new(),
            response_writers: HashMap::new(),
            #[cfg(all(test, celld_internal_tests))]
            sweeper_starts: 0,
            #[cfg(all(test, celld_internal_tests))]
            sweeper_active: 0,
            #[cfg(all(test, celld_internal_tests))]
            sweeper_exit_gate: None,
            #[cfg(all(test, celld_internal_tests))]
            pull_completion_gate: None,
        }
    }
}

impl Default for HttpStreamService {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::new(HttpStreamState::default()),
            sweeper_notify: Arc::new(tokio::sync::Notify::new()),
            owner: OnceLock::new(),
            abortable: Default::default(),
            #[cfg(all(test, celld_internal_tests))]
            registration_clock_reads: AtomicU64::new(0),
        }
    }
}

enum HttpSweepWait {
    Deadline(u64),
    Notification,
    Exit,
}

impl HttpStreamService {
    pub(crate) fn bind_domain(&self, owner: asyncrt::DomainToken) {
        if let Err(candidate) = self.owner.set(owner) {
            assert!(
                self.owner
                    .get()
                    .is_some_and(|current| current.same_owner(&candidate)),
                "one HTTP stream service was bound to two execution Domains"
            );
        }
    }

    fn next_sequence(sequence: &mut u64) -> u64 {
        let value = *sequence;
        *sequence = sequence.wrapping_add(1).max(1);
        value
    }

    fn expired_error(stream_id: u64) -> String {
        format!(
            "HTTP stream {stream_id} expired after {} seconds of inactivity",
            HTTP_STREAM_IDLE_TIMEOUT_MS / 1_000
        )
    }

    fn unknown_error(stream_id: u64) -> String {
        format!("HTTP stream {stream_id} expired or is not registered")
    }

    fn termination_result(
        stream_id: u64,
        reason: HttpStreamTerminationReason,
    ) -> Result<Option<Vec<u8>>, String> {
        match reason {
            HttpStreamTerminationReason::Finished | HttpStreamTerminationReason::Cancelled => {
                Ok(None)
            }
            HttpStreamTerminationReason::Expired => Err(Self::expired_error(stream_id)),
            HttpStreamTerminationReason::Cut => {
                Err("the request body was cut: its sender has ended".into())
            }
            HttpStreamTerminationReason::Live => Err(Self::unknown_error(stream_id)),
        }
    }

    fn remove_locked(
        state: &mut HttpStreamState,
        stream_id: u64,
        reason: HttpStreamTerminationReason,
        drain: &mut HttpStreamDrain,
    ) -> bool {
        let Some(source) = state.sources.remove(&stream_id) else {
            return false;
        };
        source.termination.commit(reason);
        if let Some(writer) = state.response_writers.remove(&stream_id) {
            drain.response_writers.push((stream_id, writer));
        }
        drain.sources.push((stream_id, source));
        true
    }

    fn close_locked(state: &mut HttpStreamState, drain: &mut HttpStreamDrain) {
        state.closed = true;
        state.sweeper_running = false;
        let mut ids = state.sources.keys().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        for id in ids {
            Self::remove_locked(state, id, HttpStreamTerminationReason::Cancelled, drain);
        }
        debug_assert!(state.response_writers.is_empty());
    }

    fn registration_clock(
        &self,
        state: &mut HttpStreamState,
        drain: &mut HttpStreamDrain,
    ) -> Option<(asyncrt::DomainToken, u64)> {
        #[cfg(all(test, celld_internal_tests))]
        self.registration_clock_reads.fetch_add(1, Ordering::SeqCst);
        let owner = self.owner.get()?.clone();
        match owner.mono_ms() {
            Ok(now_ms) => Some((owner, now_ms)),
            Err(_) => {
                Self::close_locked(state, drain);
                None
            }
        }
    }

    fn spawn_sweeper(self: &Arc<Self>, owner: &asyncrt::DomainToken) -> bool {
        let service = Arc::downgrade(self);
        #[cfg(all(test, celld_internal_tests))]
        let run_guard = {
            let mut state = self.state.lock().unwrap();
            state.sweeper_starts = state.sweeper_starts.saturating_add(1);
            state.sweeper_active = state.sweeper_active.saturating_add(1);
            HttpSweeperRunGuard {
                service: service.clone(),
            }
        };
        let owner_guard = HttpSweeperOwnerGuard {
            service: service.clone(),
            armed: true,
        };
        let notify = self.sweeper_notify.clone();
        let sweeper_owner = owner.clone();
        owner
            .spawn_detached("http-stream-idle-sweeper", async move {
                #[cfg(all(test, celld_internal_tests))]
                let _run_guard = run_guard;
                let mut owner_guard = owner_guard;
                http_stream_sweeper(service, notify, sweeper_owner, &mut owner_guard).await;
            })
            .is_ok()
    }

    fn owner_lost(self: &Arc<Self>) {
        let drain = {
            let mut state = self.state.lock().unwrap();
            let mut drain = HttpStreamDrain::default();
            // Simulation quarantine closes registration before it drops tasks.
            // Its explicit HTTP phase must remain the only place that drains
            // sources, so task and timer destructors always run first.
            if !state.closed {
                Self::close_locked(&mut state, &mut drain);
            }
            drain
        };
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
    }

    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register_source(self: &Arc<Self>, source: HttpStreamSource) -> Option<u64> {
        let stream_id = NEXT_HTTP_STREAM_ID.fetch_add(1, Ordering::Relaxed);
        self.register(stream_id, source, None).then_some(stream_id)
    }

    #[must_use = "a rejected response stream must not publish an ID"]
    pub(crate) fn register_response_pair(
        self: &Arc<Self>,
        receiver: tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>,
        writer: ResponseStreamWriter,
    ) -> Option<u64> {
        let stream_id = NEXT_HTTP_STREAM_ID.fetch_add(1, Ordering::Relaxed);
        self.register(
            stream_id,
            HttpStreamSource::Receiver(receiver),
            Some(writer),
        )
        .then_some(stream_id)
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        stream_id: u64,
        source: HttpStreamSource,
        writer: Option<ResponseStreamWriter>,
    ) -> bool {
        let mut candidate_source = Some(source);
        let mut candidate_writer = writer;
        let mut drain = HttpStreamDrain::default();
        let mut owner = None;
        let mut start_sweeper = false;
        let accepted = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                false
            } else if let Some((bound_owner, now_ms)) =
                self.registration_clock(&mut state, &mut drain)
            {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
                let generation = Self::next_sequence(&mut state.next_generation);
                let deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                state.sources.insert(
                    stream_id,
                    HttpStreamEntry::new(generation, deadline_ms, candidate_source.take().unwrap()),
                );
                if let Some(writer) = candidate_writer.take() {
                    state.response_writers.insert(stream_id, writer);
                }
                if !state.sweeper_running {
                    state.sweeper_running = true;
                    start_sweeper = true;
                }
                owner = Some(bound_owner);
                true
            } else {
                false
            }
        };

        if !accepted {
            if let Some(source) = candidate_source.take() {
                let rejected = HttpStreamEntry::new(0, 0, source);
                rejected
                    .termination
                    .commit(HttpStreamTerminationReason::Cancelled);
                drain.sources.push((stream_id, rejected));
            }
            if let Some(writer) = candidate_writer.take() {
                drain.response_writers.push((stream_id, writer));
            }
        } else if start_sweeper {
            if !self.spawn_sweeper(owner.as_ref().unwrap()) {
                self.owner_lost();
                drain.dispose_suppressing();
                return false;
            }
        } else {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
        accepted
    }

    pub(crate) fn claim(self: &Arc<Self>, stream_id: u64) -> Option<HttpStreamClaim> {
        let mut drain = HttpStreamDrain::default();
        let mut generation = None;
        {
            let mut state = self.state.lock().unwrap();
            if !state.closed {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                    } else if let Some(stream) = state.sources.get_mut(&stream_id) {
                        stream.owners = stream.owners.saturating_add(1);
                        generation = Some(stream.generation);
                    }
                }
            }
        }
        if !drain.sources.is_empty() || !drain.response_writers.is_empty() {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
        generation.map(|generation| HttpStreamClaim {
            service: self.clone(),
            stream_id,
            generation,
            armed: true,
        })
    }

    fn release_claim(&self, stream_id: u64, generation: u64) {
        let mut drain = HttpStreamDrain::default();
        let mut notify = false;
        {
            let mut state = self.state.lock().unwrap();
            let mut remove = false;
            if let Some(stream) = state
                .sources
                .get_mut(&stream_id)
                .filter(|stream| stream.generation == generation)
            {
                stream.owners = stream.owners.saturating_sub(1);
                // Checkout consumes one claim before the asynchronous pull
                // completes. Keep every leased source registered so the pull
                // can publish its result. An abandoned lease removes itself,
                // and an available source with no owners can be reclaimed now.
                remove = stream.owners == 0
                    && matches!(stream.source, HttpStreamSourceSlot::Available(_));
                notify = true;
            }
            if remove {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
            }
        }
        if notify {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
    }

    pub(crate) fn checkout_source(
        self: &Arc<Self>,
        stream_id: u64,
    ) -> Result<(HttpSourceLease, HttpStreamSource), String> {
        self.checkout(stream_id, HttpSourceLeaseMode::Pull, None)
    }

    pub(crate) fn checkout_transfer(
        self: &Arc<Self>,
        stream_id: u64,
        claim_generation: Option<u64>,
    ) -> Result<HttpTransferredStream, String> {
        let (lease, source) =
            self.checkout(stream_id, HttpSourceLeaseMode::Transfer, claim_generation)?;
        Ok(HttpTransferredStream {
            inner: http_chunk_stream(source),
            lease: HttpTransferLease::new(lease),
            finished: false,
        })
    }

    fn checkout(
        self: &Arc<Self>,
        stream_id: u64,
        mode: HttpSourceLeaseMode,
        claim_generation: Option<u64>,
    ) -> Result<(HttpSourceLease, HttpStreamSource), String> {
        let mut drain = HttpStreamDrain::default();
        let mut checkout = None;
        let mut error = None;
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                error = Some(Self::unknown_error(stream_id));
            } else {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                        error = Some(Self::expired_error(stream_id));
                    } else if !state.sources.contains_key(&stream_id) {
                        error = Some(Self::unknown_error(stream_id));
                    } else {
                        let token = Self::next_sequence(&mut state.next_token);
                        let entry = state.sources.get_mut(&stream_id).unwrap();
                        if claim_generation.is_some_and(|generation| {
                            generation != entry.generation || entry.owners == 0
                        }) {
                            error = Some(Self::unknown_error(stream_id));
                        } else {
                            let leased = HttpStreamSourceSlot::Leased { token, mode };
                            match std::mem::replace(&mut entry.source, leased) {
                                HttpStreamSourceSlot::Available(source) => {
                                    if claim_generation.is_some() {
                                        entry.owners = entry.owners.saturating_sub(1);
                                    }
                                    checkout = Some((
                                        entry.generation,
                                        token,
                                        entry.termination.clone(),
                                        source,
                                    ));
                                }
                                occupied @ HttpStreamSourceSlot::Leased { .. } => {
                                    entry.source = occupied;
                                    error = Some(format!(
                                        "HTTP stream {stream_id} source is checked out"
                                    ));
                                }
                            }
                        }
                    }
                } else {
                    error = Some(Self::unknown_error(stream_id));
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
        if let Some((generation, token, termination, source)) = checkout {
            Ok((
                HttpSourceLease {
                    service: self.clone(),
                    stream_id,
                    generation,
                    token,
                    mode,
                    termination,
                    settled: false,
                },
                source,
            ))
        } else {
            Err(error.unwrap_or_else(|| Self::unknown_error(stream_id)))
        }
    }

    pub(crate) fn complete_pull(
        &self,
        lease: &HttpSourceLease,
        source: HttpStreamSource,
        result: Result<Option<Vec<u8>>, String>,
    ) -> Result<Option<Vec<u8>>, String> {
        let mut source = Some(source);
        let mut drain = HttpStreamDrain::default();
        #[cfg(all(test, celld_internal_tests))]
        let mut completion_gate = None;
        let (answer, waiter) = {
            let mut state = self.state.lock().unwrap();
            let reason = lease.termination.reason();
            let matches = state.sources.get(&lease.stream_id).is_some_and(|entry| {
                entry.generation == lease.generation
                    && matches!(
                        entry.source,
                        HttpStreamSourceSlot::Leased {
                            token,
                            mode: HttpSourceLeaseMode::Pull,
                        } if token == lease.token
                    )
            });
            let answer = if reason != HttpStreamTerminationReason::Live || !matches {
                Self::termination_result(lease.stream_id, reason)
            } else {
                match result {
                    Ok(Some(bytes)) => {
                        let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
                        if let Some(now_ms) = now_ms {
                            let entry = state.sources.get_mut(&lease.stream_id).unwrap();
                            entry.source = HttpStreamSourceSlot::Available(source.take().unwrap());
                            entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                            Ok(Some(bytes))
                        } else {
                            Self::close_locked(&mut state, &mut drain);
                            Ok(None)
                        }
                    }
                    Ok(None) => {
                        Self::remove_locked(
                            &mut state,
                            lease.stream_id,
                            HttpStreamTerminationReason::Finished,
                            &mut drain,
                        );
                        Ok(None)
                    }
                    Err(error) => {
                        Self::remove_locked(
                            &mut state,
                            lease.stream_id,
                            HttpStreamTerminationReason::Finished,
                            &mut drain,
                        );
                        Err(error)
                    }
                }
            };
            // Restoring the source lets a successor lease register a waiter
            // as soon as this lock opens. Take only this lease's waiter while
            // the registry still prevents that successor checkout.
            let waiter = lease.termination.take_waiter();
            #[cfg(all(test, celld_internal_tests))]
            if state
                .pull_completion_gate
                .as_ref()
                .is_some_and(|candidate| candidate.stream_id == lease.stream_id)
            {
                completion_gate = state.pull_completion_gate.take();
            }
            (answer, waiter)
        };
        #[cfg(all(test, celld_internal_tests))]
        if let Some(gate) = completion_gate {
            gate.pause();
        }
        if let Some(source) = source {
            drain.detached_sources.push((lease.stream_id, source));
        }
        self.sweeper_notify.notify_one();
        // The waiter must be disposed before an arbitrary source destructor.
        // Both can panic, so catch both cleanups and retain only the first.
        dispose_http_completion(waiter, drain);
        answer
    }

    fn transferred_activity(
        &self,
        stream_id: u64,
        generation: u64,
        token: u64,
        termination: &HttpStreamTermination,
    ) -> Result<(), HttpStreamTerminationReason> {
        let mut state = self.state.lock().unwrap();
        let reason = termination.reason();
        if reason != HttpStreamTerminationReason::Live {
            return Err(reason);
        }
        let Some(entry) = state.sources.get_mut(&stream_id).filter(|entry| {
            entry.generation == generation
                && matches!(
                    entry.source,
                    HttpStreamSourceSlot::Leased {
                        token: current,
                        mode: HttpSourceLeaseMode::Transfer,
                    } if current == token
                )
        }) else {
            return Err(termination.reason());
        };
        let Some(now_ms) = self.owner.get().and_then(|owner| owner.mono_ms().ok()) else {
            return Err(HttpStreamTerminationReason::Cancelled);
        };
        entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
        Ok(())
    }

    fn finish_lease(
        &self,
        stream_id: u64,
        generation: u64,
        token: u64,
        mode: HttpSourceLeaseMode,
        termination: &HttpStreamTermination,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let mut drain = HttpStreamDrain::default();
        let winning_reason = {
            let mut state = self.state.lock().unwrap();
            let matches = state.sources.get(&stream_id).is_some_and(|entry| {
                entry.generation == generation
                    && matches!(
                        entry.source,
                        HttpStreamSourceSlot::Leased {
                            token: current,
                            mode: current_mode,
                        } if current == token && current_mode == mode
                    )
            });
            if matches {
                let committed_reason = termination.reason();
                let removal_reason = if committed_reason == HttpStreamTerminationReason::Live {
                    requested_reason
                } else {
                    committed_reason
                };
                Self::remove_locked(&mut state, stream_id, removal_reason, &mut drain);
            }
            let reason = termination.reason();
            if reason == HttpStreamTerminationReason::Live {
                HttpStreamTerminationReason::Cancelled
            } else {
                reason
            }
        };
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
        winning_reason
    }

    fn cancel_lease(&self, lease: &HttpSourceLease) {
        self.finish_lease(
            lease.stream_id,
            lease.generation,
            lease.token,
            lease.mode,
            &lease.termination,
            HttpStreamTerminationReason::Cancelled,
        );
    }

    pub(crate) fn cancel_source(&self, stream_id: u64) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            Self::remove_locked(
                &mut state,
                stream_id,
                HttpStreamTerminationReason::Cancelled,
                &mut drain,
            );
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    /// End a body that its sender still writes. The receiver gets an error, as
    /// a clean end would make the part look whole. A body that the sender has
    /// closed is complete, and the receiver can take its time to read the rest.
    pub(crate) fn cut_source(&self, stream_id: u64) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            if state.response_writers.contains_key(&stream_id) {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cut,
                    &mut drain,
                );
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    pub(crate) fn begin_activity(
        self: &Arc<Self>,
        stream_id: u64,
        kind: HttpStreamActivityKind,
    ) -> Result<HttpStreamActivity, HttpStreamActivityError> {
        let mut drain = HttpStreamDrain::default();
        let mut acquired = None;
        let mut error = None;
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                error = Some(HttpStreamActivityError::Closed);
            } else {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                        error = Some(HttpStreamActivityError::Gone);
                    } else {
                        let endpoints = state
                            .response_writers
                            .get(&stream_id)
                            .map(|writer| (writer.writer.clone(), writer.finished.clone()));
                        if let (Some(entry), Some((writer, finished))) =
                            (state.sources.get_mut(&stream_id), endpoints)
                        {
                            if entry.closing {
                                error = Some(HttpStreamActivityError::Closing);
                            } else {
                                match kind {
                                    HttpStreamActivityKind::Write => {
                                        entry.active_writes = entry.active_writes.saturating_add(1)
                                    }
                                    HttpStreamActivityKind::Close => {
                                        entry.active_closes = entry.active_closes.saturating_add(1);
                                        entry.closing = true;
                                    }
                                }
                                acquired = Some((writer, finished, entry.generation));
                            }
                        }
                    }
                } else if state.closed {
                    error = Some(HttpStreamActivityError::Closed);
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
        let Some((writer, finished, generation)) = acquired else {
            return Err(error.unwrap_or(HttpStreamActivityError::Gone));
        };
        Ok(HttpStreamActivity {
            writer,
            finished,
            lease: HttpStreamActivityLease {
                service: self.clone(),
                stream_id,
                generation,
                kind,
                active: true,
            },
        })
    }

    fn finish_activity(
        &self,
        stream_id: u64,
        generation: u64,
        kind: HttpStreamActivityKind,
        remove_writer: bool,
    ) {
        let mut removed_writer = None;
        {
            let mut state = self.state.lock().unwrap();
            let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
            if let Some(entry) = state
                .sources
                .get_mut(&stream_id)
                .filter(|entry| entry.generation == generation)
            {
                match kind {
                    HttpStreamActivityKind::Write => {
                        entry.active_writes = entry.active_writes.saturating_sub(1)
                    }
                    HttpStreamActivityKind::Close => {
                        entry.active_closes = entry.active_closes.saturating_sub(1);
                        entry.closing = false;
                    }
                }
                if let Some(now_ms) = now_ms {
                    entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                }
                if remove_writer {
                    removed_writer = state.response_writers.remove(&stream_id);
                }
            }
        }
        self.sweeper_notify.notify_one();
        drop(removed_writer);
    }

    fn abandon_activity(&self, stream_id: u64, generation: u64, kind: HttpStreamActivityKind) {
        {
            let mut state = self.state.lock().unwrap();
            if let Some(entry) = state
                .sources
                .get_mut(&stream_id)
                .filter(|entry| entry.generation == generation)
            {
                match kind {
                    HttpStreamActivityKind::Write => {
                        entry.active_writes = entry.active_writes.saturating_sub(1)
                    }
                    HttpStreamActivityKind::Close => {
                        entry.active_closes = entry.active_closes.saturating_sub(1);
                        entry.closing = false;
                    }
                }
            }
        }
        // Drop does not read the clock or manufacture activity. It only makes
        // the previous successful-activity deadline eligible again.
        self.sweeper_notify.notify_one();
    }

    fn cancel_activity_pair(&self, stream_id: u64, generation: u64, kind: HttpStreamActivityKind) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            let matches = state
                .sources
                .get(&stream_id)
                .is_some_and(|entry| entry.generation == generation);
            if matches {
                if let Some(entry) = state.sources.get_mut(&stream_id) {
                    match kind {
                        HttpStreamActivityKind::Write => {
                            entry.active_writes = entry.active_writes.saturating_sub(1)
                        }
                        HttpStreamActivityKind::Close => {
                            entry.active_closes = entry.active_closes.saturating_sub(1)
                        }
                    }
                }
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    pub(crate) fn writer_close_watch(&self, stream_id: u64) -> Option<ResponseStreamCloseWatch> {
        let state = self.state.lock().unwrap();
        if state.closed {
            return None;
        }
        state
            .response_writers
            .get(&stream_id)
            .map(|stream| (stream.writer.clone(), stream.finished.subscribe()))
    }

    fn sweep_step(&self, owner: &asyncrt::DomainToken) -> (HttpSweepWait, HttpStreamDrain) {
        let mut drain = HttpStreamDrain::default();
        let wait = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                state.sweeper_running = false;
                HttpSweepWait::Exit
            } else if let Ok(now_ms) = owner.mono_ms() {
                let mut due = state
                    .sources
                    .iter()
                    .filter_map(|(id, entry)| entry.is_due(now_ms).then_some(*id))
                    .collect::<Vec<_>>();
                due.sort_unstable();
                for id in due {
                    Self::remove_locked(
                        &mut state,
                        id,
                        HttpStreamTerminationReason::Expired,
                        &mut drain,
                    );
                }
                if state.sources.is_empty() {
                    state.sweeper_running = false;
                    HttpSweepWait::Exit
                } else if let Some(deadline_ms) = state
                    .sources
                    .values()
                    .filter(|entry| entry.is_expiry_eligible())
                    .map(|entry| entry.deadline_ms)
                    .min()
                {
                    HttpSweepWait::Deadline(deadline_ms)
                } else {
                    HttpSweepWait::Notification
                }
            } else {
                Self::close_locked(&mut state, &mut drain);
                HttpSweepWait::Exit
            }
        };
        (wait, drain)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn source_exists_for_test(&self, stream_id: u64) -> bool {
        self.state.lock().unwrap().sources.contains_key(&stream_id)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn writer_exists_for_test(&self, stream_id: u64) -> bool {
        self.state
            .lock()
            .unwrap()
            .response_writers
            .contains_key(&stream_id)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn termination_for_test(
        &self,
        stream_id: u64,
    ) -> Option<Arc<HttpStreamTermination>> {
        self.state
            .lock()
            .unwrap()
            .sources
            .get(&stream_id)
            .map(|entry| entry.termination.clone())
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn lock_is_available_for_test(&self) -> bool {
        self.state.try_lock().is_ok()
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn arm_sweeper_exit_for_test(&self) -> Arc<HttpSweeperExitGate> {
        let gate = Arc::new(HttpSweeperExitGate::new());
        let mut state = self.state.lock().unwrap();
        assert!(state.sweeper_exit_gate.replace(gate.clone()).is_none());
        gate
    }

    #[cfg(all(test, celld_internal_tests))]
    fn take_sweeper_exit_gate_for_test(&self) -> Option<Arc<HttpSweeperExitGate>> {
        self.state.lock().unwrap().sweeper_exit_gate.take()
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn sweeper_state_for_test(&self) -> (u64, usize, bool) {
        let state = self.state.lock().unwrap();
        (
            state.sweeper_starts,
            state.sweeper_active,
            state.sweeper_running,
        )
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn registration_clock_reads_for_test(&self) -> u64 {
        self.registration_clock_reads.load(Ordering::SeqCst)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn arm_pull_completion_after_unlock_for_test(
        &self,
        stream_id: u64,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (reached_sender, reached_receiver) = std::sync::mpsc::sync_channel(1);
        let (release_sender, release_receiver) = std::sync::mpsc::sync_channel(1);
        let gate = HttpPullCompletionGate {
            stream_id,
            reached: reached_sender,
            release: release_receiver,
        };
        assert!(self
            .state
            .lock()
            .unwrap()
            .pull_completion_gate
            .replace(gate)
            .is_none());
        (reached_receiver, release_sender)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn closing_for_test(&self, stream_id: u64) -> bool {
        self.state
            .lock()
            .unwrap()
            .sources
            .get(&stream_id)
            .is_some_and(|entry| entry.closing)
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn quarantine(&self) {
        self.state.lock().unwrap().closed = true;
        self.sweeper_notify.notify_one();
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn close(&self) {
        let drain = {
            let mut state = self.state.lock().unwrap();
            let mut drain = HttpStreamDrain::default();
            Self::close_locked(&mut state, &mut drain);
            drain
        };
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }
}

impl Drop for HttpStreamService {
    fn drop(&mut self) {
        // The final runtime anchor can disappear before an explicit Domain
        // close. Exclusive access still makes a poisoned registry safe to
        // drain, so commit every termination before arbitrary cleanup runs.
        let state = match self.state.get_mut() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut drain = HttpStreamDrain::default();
        Self::close_locked(state, &mut drain);
        drain.dispose_suppressing();
    }
}

async fn http_stream_sweeper(
    service: Weak<HttpStreamService>,
    notify: Arc<tokio::sync::Notify>,
    owner: asyncrt::DomainToken,
    owner_guard: &mut HttpSweeperOwnerGuard,
) {
    loop {
        // Create the notification future before the registry snapshot. A
        // registration between the snapshot and the await leaves a permit, so
        // the sole sweeper cannot sleep through an earlier deadline.
        let notified = notify.notified();
        let Some(service) = service.upgrade() else {
            return;
        };
        let (wait, drain) = service.sweep_step(&owner);
        #[cfg(all(test, celld_internal_tests))]
        let exit_gate = matches!(wait, HttpSweepWait::Exit)
            .then(|| service.take_sweeper_exit_gate_for_test())
            .flatten();
        drop(service);
        // An abandoned source can own a panicking destructor. The leak
        // backstop must still service later entries after that failure.
        drain.dispose_suppressing();
        match wait {
            HttpSweepWait::Exit => {
                #[cfg(all(test, celld_internal_tests))]
                if let Some(gate) = exit_gate {
                    gate.wait().await;
                }
                owner_guard.disarm();
                return;
            }
            HttpSweepWait::Notification => notified.await,
            HttpSweepWait::Deadline(deadline_ms) => {
                let Ok(sleep) = owner.sleep_until(deadline_ms) else {
                    return;
                };
                crate::asyncrt::select_biased! {
                    "a registry notification wins a deadline tie so the next sweep uses the refreshed deadline";
                    _ = notified => {}
                    _ = sleep => {}
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum HttpStreamActivityKind {
    Write,
    Close,
}

#[derive(Clone, Copy)]
pub(crate) enum HttpStreamActivityError {
    Closed,
    Gone,
    Closing,
}

impl HttpStreamActivityError {
    pub(crate) fn write_message(self) -> &'static str {
        match self {
            Self::Closed => HTTP_STREAM_REGISTRATION_CLOSED,
            Self::Gone | Self::Closing => RESPONSE_STREAM_CONSUMER_CANCELED,
        }
    }
}

struct HttpStreamActivityLease {
    service: Arc<HttpStreamService>,
    stream_id: u64,
    generation: u64,
    kind: HttpStreamActivityKind,
    active: bool,
}

pub(crate) struct HttpStreamActivity {
    writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    finished: tokio::sync::watch::Sender<bool>,
    lease: HttpStreamActivityLease,
}

impl HttpStreamActivityLease {
    fn succeed(mut self, remove_writer: bool) {
        self.active = false;
        self.service
            .finish_activity(self.stream_id, self.generation, self.kind, remove_writer);
    }

    fn cancel_pair(mut self) {
        self.active = false;
        self.service
            .cancel_activity_pair(self.stream_id, self.generation, self.kind);
    }
}

impl Drop for HttpStreamActivityLease {
    fn drop(&mut self) {
        if self.active {
            self.service
                .abandon_activity(self.stream_id, self.generation, self.kind);
        }
    }
}

pub(crate) struct HttpSourceLease {
    service: Arc<HttpStreamService>,
    stream_id: u64,
    generation: u64,
    token: u64,
    mode: HttpSourceLeaseMode,
    pub(crate) termination: Arc<HttpStreamTermination>,
    pub(crate) settled: bool,
}

struct HttpPull {
    // Struct fields drop in declaration order. Registry removal therefore
    // commits before an arbitrary checked-out source destructor can re-enter
    // the service or panic when a pending read future is abandoned.
    lease: HttpSourceLease,
    source: HttpStreamSource,
}

impl Drop for HttpSourceLease {
    fn drop(&mut self) {
        // A settled path already took its waiter while it still owned the
        // registry slot. Taking again here could clear a successor's waiter.
        if self.settled {
            return;
        }
        let waiter = self.termination.take_waiter();
        self.service.cancel_lease(self);
        dispose_http_waiter_suppressing(waiter);
    }
}

struct HttpTransferLease {
    inner: Option<HttpSourceLease>,
}

impl HttpTransferLease {
    fn new(lease: HttpSourceLease) -> Self {
        debug_assert_eq!(lease.mode, HttpSourceLeaseMode::Transfer);
        Self { inner: Some(lease) }
    }

    fn termination(&self) -> &HttpStreamTermination {
        &self.inner.as_ref().unwrap().termination
    }

    fn stream_id(&self) -> u64 {
        self.inner.as_ref().unwrap().stream_id
    }

    fn successful_activity(&self) -> Result<(), HttpStreamTerminationReason> {
        let lease = self.inner.as_ref().unwrap();
        let result = lease.service.transferred_activity(
            lease.stream_id,
            lease.generation,
            lease.token,
            &lease.termination,
        );
        dispose_http_waiter_suppressing(lease.termination.take_waiter());
        result
    }

    fn finish(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let mut lease = self.inner.take().unwrap();
        lease.settled = true;
        let waiter = lease.termination.take_waiter();
        let winning_reason = lease.service.finish_lease(
            lease.stream_id,
            lease.generation,
            lease.token,
            lease.mode,
            &lease.termination,
            requested_reason,
        );
        dispose_http_waiter_suppressing(waiter);
        winning_reason
    }
}

pub(crate) struct HttpTransferredStream {
    // The lease drops first, so registry cancellation commits before an
    // arbitrary source destructor can re-enter the service or panic.
    lease: HttpTransferLease,
    inner: HttpChunkStream,
    finished: bool,
}

enum HttpTransferredEvent {
    Chunk(Vec<u8>),
    Error(String),
    End,
    Terminated(HttpStreamTerminationReason),
}

fn transferred_termination_poll(
    stream_id: u64,
    reason: HttpStreamTerminationReason,
) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
    match HttpStreamService::termination_result(stream_id, reason) {
        Ok(None) => std::task::Poll::Ready(None),
        Ok(Some(bytes)) => std::task::Poll::Ready(Some(Ok(bytes))),
        Err(error) => std::task::Poll::Ready(Some(Err(error))),
    }
}

impl HttpTransferredStream {
    fn termination_handle(&self) -> Arc<HttpStreamTermination> {
        self.lease.inner.as_ref().unwrap().termination.clone()
    }

    /// Poll the transferred source without committing a natural terminal
    /// event. `poll_next` commits it.
    fn poll_event(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<HttpTransferredEvent> {
        debug_assert!(!self.finished);
        if let std::task::Poll::Ready(reason) = self.lease.termination().poll_reason(context) {
            return std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason));
        }
        match self.inner.as_mut().poll_next(context) {
            std::task::Poll::Ready(Some(Ok(bytes))) => match self.lease.successful_activity() {
                Ok(()) => std::task::Poll::Ready(HttpTransferredEvent::Chunk(bytes)),
                Err(reason) => std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason)),
            },
            std::task::Poll::Ready(Some(Err(error))) => {
                std::task::Poll::Ready(HttpTransferredEvent::Error(error))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(HttpTransferredEvent::End),
            std::task::Poll::Pending => match self.lease.termination().poll_reason(context) {
                std::task::Poll::Ready(reason) => {
                    std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason))
                }
                std::task::Poll::Pending => std::task::Poll::Pending,
            },
        }
    }

    fn finish(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let winning_reason = self.lease.finish(requested_reason);
        self.finished = true;
        winning_reason
    }

    fn finish_poll(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
        let stream_id = self.lease.stream_id();
        let winning_reason = self.finish(requested_reason);
        transferred_termination_poll(stream_id, winning_reason)
    }
}

impl futures_util::Stream for HttpTransferredStream {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.finished {
            return std::task::Poll::Ready(None);
        }
        let this = self.as_mut().get_mut();
        match this.poll_event(context) {
            std::task::Poll::Ready(HttpTransferredEvent::Chunk(bytes)) => {
                std::task::Poll::Ready(Some(Ok(bytes)))
            }
            std::task::Poll::Ready(HttpTransferredEvent::Error(error)) => {
                let stream_id = this.lease.stream_id();
                let winning_reason = this.finish(HttpStreamTerminationReason::Finished);
                if winning_reason == HttpStreamTerminationReason::Finished {
                    std::task::Poll::Ready(Some(Err(error)))
                } else {
                    transferred_termination_poll(stream_id, winning_reason)
                }
            }
            std::task::Poll::Ready(HttpTransferredEvent::End) => {
                this.finish_poll(HttpStreamTerminationReason::Finished)
            }
            std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason)) => {
                this.finish_poll(reason)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

pub(crate) struct HttpStreamClaim {
    pub(crate) service: Arc<HttpStreamService>,
    stream_id: u64,
    generation: u64,
    armed: bool,
}

impl HttpStreamClaim {
    fn is_whole(&self) -> bool {
        let state = self.service.state.lock().unwrap();
        state.sources.get(&self.stream_id).is_some_and(|entry| {
            entry.generation == self.generation
                && matches!(entry.source, HttpStreamSourceSlot::Available(_))
        })
    }

    fn take_source(mut self) -> Result<HttpTransferredStream, String> {
        let source = self
            .service
            .checkout_transfer(self.stream_id, Some(self.generation));
        if source.is_ok() {
            self.armed = false;
        }
        source
    }
}

impl Drop for HttpStreamClaim {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            let service = self.service.clone();
            let stream_id = self.stream_id;
            let generation = self.generation;
            run_http_cleanup_from_drop(move || {
                service.release_claim(stream_id, generation);
            });
        }
    }
}

pub(crate) fn http_stream_service() -> Arc<HttpStreamService> {
    asyncrt::runtime_services().http_streams()
}

fn register_http_stream(source: HttpStreamSource) -> Option<u64> {
    http_stream_service().register_source(source)
}

pub(crate) fn claim_http_stream(stream_id: u64) -> Option<HttpStreamClaim> {
    http_stream_service().claim(stream_id)
}

/// Encode a host response for the JS side. A text body crosses as a
/// JS string (cheap, lossless), binary as a byte array, and a streaming body
/// by id — serializing a Vec<u8> as a JSON number array is the dominant cost
/// for real DO responses. `ws_target` is carried by the paths that can answer
/// with a WebSocket upgrade, through `js::encode_subrequest_response`.
pub(crate) fn encode_http_response(
    mut response: HttpResponse,
    ws_target: bool,
    stream_service: &Arc<HttpStreamService>,
) -> Result<asyncrt::OpOut, String> {
    let mut obj = serde_json::json!({
        "status": response.status,
        "headers": response.headers,
    });
    if ws_target {
        let target = match response.websocket.as_ref() {
            Some(HttpResponseWebSocket::Cell(target)) => Some(target),
            _ => None,
        };
        obj["wsTarget"] = serde_json::json!(target);
    }
    if let Some(stream) = response.stream.take() {
        let Some(stream_id) = stream_service.register_source(HttpStreamSource::Stream(stream))
        else {
            return Err(HTTP_STREAM_REGISTRATION_CLOSED.into());
        };
        obj["streamId"] = serde_json::json!(stream_id);
    } else {
        match std::str::from_utf8(&response.body) {
            Ok(text) => obj["body"] = serde_json::Value::String(text.into()),
            // As JSON each byte was a number, with 32 bytes of memory in the host. That
            // this can go beside the JSON is from a patch series for ds.5 (0012).
            Err(_) => return Ok(asyncrt::OpOut::Reply(obj.to_string(), response.body)),
        }
    }
    Ok(obj.to_string().into())
}

/// Reclaims a streamed request body if a host dispatch fails before the
/// target installs a request context. A successful dispatch disarms this
/// fallback because the target context then owns the unread tail.
pub struct RequestBodyGuard(pub(crate) Option<HttpStreamClaim>);

impl RequestBodyGuard {
    pub fn of(body: &RequestBody) -> Self {
        Self(body.stream_id().and_then(claim_http_stream))
    }

    pub(crate) fn transferred(claim: HttpStreamClaim) -> Self {
        Self(Some(claim))
    }

    pub fn disarm(&mut self) {
        drop(self.0.take());
    }

    /// Whether nobody has begun to read the body.
    pub fn is_whole(&self) -> bool {
        self.0.as_ref().is_some_and(HttpStreamClaim::is_whole)
    }

    pub(crate) fn take_stream(&mut self, stream_id: u64) -> Result<HttpTransferredStream, String> {
        let Some(claim) = self.0.take() else {
            return Err(format!("body stream {stream_id} is not registered"));
        };
        if claim.stream_id != stream_id {
            let claimed = claim.stream_id;
            self.0 = Some(claim);
            return Err(format!(
                "body stream {stream_id} does not match ownership claim {claimed}"
            ));
        }
        claim.take_source()
    }
}

impl Drop for RequestBodyGuard {
    fn drop(&mut self) {
        let claim = self.0.take();
        run_http_cleanup_from_drop(|| drop(claim));
    }
}

/// Take exclusive ownership of a registered request source.
///
/// The returned stream removes the registry hop, so its eventual consumer
/// supplies the backpressure and dropping that consumer cancels the source.
pub fn take_body_stream(stream_id: u64) -> Result<HttpChunkStream, String> {
    http_stream_service()
        .checkout_transfer(stream_id, None)
        .map(|source| Box::pin(source) as HttpChunkStream)
}

pub(crate) async fn next_http_stream_chunk(
    source: &mut HttpStreamSource,
) -> Result<Option<Vec<u8>>, String> {
    match source {
        HttpStreamSource::Receiver(receiver) => match receiver.recv().await {
            Some(Ok(bytes)) => Ok(Some(bytes)),
            Some(Err(error)) => Err(error),
            None => Ok(None),
        },
        HttpStreamSource::Stream(stream) => stream.next().await.transpose(),
    }
}

pub(crate) fn settle_http_stream_read(
    mut lease: HttpSourceLease,
    source: HttpStreamSource,
    next: Option<Result<Option<Vec<u8>>, String>>,
) -> Result<Option<Vec<u8>>, String> {
    lease.settled = true;
    let service = lease.service.clone();
    let result = next.unwrap_or_else(|| {
        HttpStreamService::termination_result(lease.stream_id, lease.termination.reason())
    });
    service.complete_pull(&lease, source, result)
}

/// Build the future used by the JavaScript read op.
///
/// Checkout stays synchronous because the op reserves the source before it
/// enqueues asynchronous work. Internal tests call this constructor so they
/// exercise the same checkout and completion transitions as the op.
pub(crate) fn http_stream_read(
    service: Arc<HttpStreamService>,
    stream_id: u64,
) -> impl std::future::Future<Output = Result<Option<Vec<u8>>, String>> + Send + 'static {
    let checkout = service.checkout_source(stream_id);
    async move {
        let (lease, source) = checkout?;
        let mut pull = HttpPull { lease, source };
        let termination = pull.lease.termination.clone();
        let next = crate::asyncrt::select! {
            result = next_http_stream_chunk(&mut pull.source) => Some(result),
            _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => None,
        };
        let HttpPull { lease, source } = pull;
        settle_http_stream_read(lease, source, next)
    }
}

#[cfg(all(test, celld_internal_tests))]
pub(crate) fn http_stream_read_source_first_for_test(
    service: Arc<HttpStreamService>,
    stream_id: u64,
) -> impl std::future::Future<Output = Result<Option<Vec<u8>>, String>> + Send + 'static {
    let checkout = service.checkout_source(stream_id);
    async move {
        let (lease, source) = checkout?;
        let mut pull = HttpPull { lease, source };
        let termination = pull.lease.termination.clone();
        let next = crate::asyncrt::select_biased! {
            "the source-first test probe makes a ready source win a termination tie";
            result = next_http_stream_chunk(&mut pull.source) => Some(result),
            _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => None,
        };
        let HttpPull { lease, source } = pull;
        settle_http_stream_read(lease, source, next)
    }
}

pub(crate) async fn response_stream_write(
    service: Arc<HttpStreamService>,
    stream_id: u64,
    bytes: Option<Vec<u8>>,
) -> Result<(), String> {
    let Some(bytes) = bytes else {
        return Err("response stream chunks must be ArrayBuffer views".into());
    };
    // Acquire on the first poll. Merely constructing and dropping this
    // future cannot read the Domain clock or create transient activity.
    let activity = service
        .begin_activity(stream_id, HttpStreamActivityKind::Write)
        .map_err(|error| error.write_message().to_string())?;
    if activity.writer.send(Ok(bytes)).await.is_err() {
        activity.lease.cancel_pair();
        return Err(RESPONSE_STREAM_CONSUMER_CANCELED.into());
    }
    activity.lease.succeed(false);
    Ok(())
}

pub(crate) async fn response_stream_close(
    service: Arc<HttpStreamService>,
    stream_id: u64,
    error: String,
) -> Result<(), String> {
    // Missing and expired writers preserve the producer harness's
    // idempotent close contract. A live close reservation is different: a
    // second terminal operation must not race the first one.
    let activity = match service.begin_activity(stream_id, HttpStreamActivityKind::Close) {
        Ok(activity) => activity,
        Err(HttpStreamActivityError::Closed) => return Err(HTTP_STREAM_REGISTRATION_CLOSED.into()),
        Err(HttpStreamActivityError::Gone) => return Ok(()),
        Err(HttpStreamActivityError::Closing) => {
            return Err(RESPONSE_STREAM_CLOSE_IN_PROGRESS.into())
        }
    };
    if error.is_empty() {
        let _ = activity.finished.send(true);
    } else {
        if activity.writer.send(Err(error)).await.is_err() {
            activity.lease.cancel_pair();
            return Ok(());
        }
        // A cancelled backpressured close must leave the producer watch
        // open. Publish completion only after the terminal item is queued.
        let _ = activity.finished.send(true);
    }
    activity.lease.succeed(true);
    Ok(())
}

/// The body of a `fetch()` response, which ends with an error when nothing comes
/// for `silence`. Each chunk begins a new wait, so a body that goes on has no
/// limit. The deadline of the registry cannot do this: a read that waits holds
/// the entry, and only entries that nobody holds expire.
pub(crate) fn fetch_body_stream(
    response: reqwest::Response,
    silence: std::time::Duration,
) -> HttpChunkStream {
    let body = Box::pin(response.bytes_stream());
    Box::pin(futures_util::stream::unfold(
        Some(body),
        move |body| async move {
            let mut body = body?;
            match asyncrt::timeout(silence, body.next()).await {
                Ok(Some(chunk)) => {
                    let chunk = chunk
                        .map(|bytes| bytes.to_vec())
                        .map_err(|error| format!("response stream: {error}"));
                    Some((chunk, Some(body)))
                }
                Ok(None) => None,
                Err(_) => {
                    let error = format!("response stream: no data for {} s", silence.as_secs());
                    Some((Err(error), None))
                }
            }
        },
    ))
}

/// Tells the wait for a `fetch()` response how the request body goes. A long
/// upload is not a server that does not answer, and neither is a source that
/// gives nothing for a while.
#[derive(Clone, Default)]
pub(crate) struct UploadProgress(Arc<UploadProgressState>);

#[derive(Default)]
struct UploadProgressState {
    waits_for_source: std::sync::atomic::AtomicBool,
    over: std::sync::atomic::AtomicBool,
    moved: tokio::sync::Notify,
}

/// Goes with the body, which the client can drop before its end.
struct UploadEnd(UploadProgress);

impl Drop for UploadEnd {
    fn drop(&mut self) {
        self.0.end();
    }
}

tokio::task_local! {
    /// The upload of the `fetch()` that is being polled.
    static UPLOAD: UploadProgress;
}

/// A redirect that is followed takes no streamed body along, so from here on the wait is for
/// the next server. The client can still hold the body then, and poll it: it goes on to send
/// it to a server that has answered early and keeps the connection.
pub(crate) fn upload_is_over() {
    let _ = UPLOAD.try_with(UploadProgress::end);
}

impl UploadProgress {
    /// The body to send. A cancelled stream just ends, which would tell the
    /// peer that a cut body is whole, so here it ends with an error.
    pub(crate) fn watch(self, mut body: HttpTransferredStream) -> HttpChunkStream {
        let termination = body.termination_handle();
        let sent = UploadEnd(self);
        Box::pin(futures_util::stream::poll_fn(move |context| {
            let mut next = body.poll_next_unpin(context);
            if matches!(next, std::task::Poll::Ready(None))
                && termination.reason() == HttpStreamTerminationReason::Cancelled
            {
                next = std::task::Poll::Ready(Some(Err("the request body was cut".into())));
            }
            let waits = next.is_pending();
            let progress = &sent.0 .0;
            let waited = progress.waits_for_source.swap(waits, Ordering::AcqRel);
            if (!waits || !waited) && !progress.over.load(Ordering::Acquire) {
                progress.moved.notify_one();
            }
            next
        }))
    }

    /// The body no longer counts, even if somebody still reads it.
    fn end(&self) {
        self.0.over.store(true, Ordering::Release);
        self.0.moved.notify_one();
    }

    fn waits_for_source(&self) -> bool {
        self.0.waits_for_source.load(Ordering::Acquire) && !self.0.over.load(Ordering::Acquire)
    }

    /// The result of `send`, or `None` when the peer did nothing for `silence`.
    pub(crate) async fn timeout<F: std::future::Future>(
        &self,
        silence: std::time::Duration,
        send: F,
    ) -> Option<F::Output> {
        let mut send = std::pin::pin!(UPLOAD.scope(self.clone(), send));
        loop {
            let moved = std::pin::pin!(self.0.moved.notified());
            let step = futures_util::future::select(send.as_mut(), moved);
            match asyncrt::timeout(silence, step).await {
                Ok(futures_util::future::Either::Left((output, _))) => return Some(output),
                Ok(futures_util::future::Either::Right(_)) => {}
                Err(_) if self.waits_for_source() => {}
                Err(_) => return None,
            }
        }
    }
}

/// Move a host response source into a directly-polled stream. No pump task is
/// needed: the eventual HTTP or JS consumer supplies the backpressure.
fn http_chunk_stream(source: HttpStreamSource) -> HttpChunkStream {
    match source {
        HttpStreamSource::Receiver(receiver) => {
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(receiver))
        }
        HttpStreamSource::Stream(stream) => stream,
    }
}

/// The words of workerd for a half that lags too far behind.
const TEE_BUFFER_EXCEEDED: &str = "ReadableStream.tee() buffer limit exceeded. This error \
    usually occurs when a Request or Response with a large body is cloned, then only one of \
    the clones is read, forcing the Workers runtime to buffer the entire body in memory. To \
    fix this issue, remove unnecessary calls to Request/Response.clone() and \
    ReadableStream.tee(), and always read clones/tees in parallel.";

/// How long the faster half waits for the slower one when no more may wait in memory.
const TEE_STALL: std::time::Duration = std::time::Duration::from_secs(60);

/// What may wait for the slower half of one divided body.
fn tee_buffer_bytes() -> usize {
    static BYTES: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        let set = crate::env_vars::positive::<usize>("CELLD_TEE_BUFFER_MB");
        let share = || crate::machine::total_memory_bytes().unwrap_or(4 << 30) / 16;
        let default = || (share() >> 20).clamp(1, 128) as usize;
        set.ok().flatten().unwrap_or_else(default) << 20
    });
    *BYTES
}

/// A body divided in two. The source is read when either half asks, as in workerd, and
/// what the other half has not read waits in its queue. So a half can be read after the
/// other, or never.
///
/// Only a chunk that does not fit in that queue is over the limit, and not a full queue:
/// the source may have ended. So the tee takes the chunk to know it, and holds at most
/// this one beside the queue. A chunk that is larger than the limit fits in an empty
/// queue, or no half could ever have it.
struct HttpTee {
    state: std::sync::Mutex<HttpTeeState>,
    /// Outside the lock, because the source can wake while a poll of it holds that.
    wakers: [futures_util::task::AtomicWaker; 2],
    limit: usize,
    stall: std::time::Duration,
}

struct HttpTeeState {
    source: Option<HttpTransferredStream>,
    /// The end of the source, and its error if it had one.
    end: Option<Option<String>>,
    /// The chunk that did not fit. Neither half has it yet.
    next: Option<Vec<u8>>,
    halves: [HttpTeeQueue; 2],
    stall: Option<asyncrt::Sleep>,
}

#[derive(Default)]
struct HttpTeeQueue {
    chunks: std::collections::VecDeque<Vec<u8>>,
    bytes: usize,
    read: bool,
    closed: bool,
    cut: bool,
}

impl HttpTeeQueue {
    fn close(&mut self) {
        self.closed = true;
        self.chunks = Default::default();
        self.bytes = 0;
    }
}

/// The source and the clock wake both halves: the one that polled last can be gone.
impl std::task::Wake for HttpTee {
    fn wake(self: Arc<Self>) {
        self.wakers.iter().for_each(|waker| waker.wake());
    }
}

impl HttpTee {
    fn poll(
        self: &Arc<Self>,
        half: usize,
        context: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
        use std::task::Poll;
        self.wakers[half].register(context.waker());
        let waker = std::task::Waker::from(self.clone());
        let mut context = std::task::Context::from_waker(&waker);
        // Its destructor can enter this module again, so it runs after the lock.
        let mut ended_source = None;
        let mut state = self.state.lock().unwrap();
        let HttpTeeState {
            source,
            end,
            next,
            halves,
            stall,
        } = &mut *state;
        let [first, second] = halves;
        let (mine, other) = if half == 0 {
            (first, second)
        } else {
            (second, first)
        };
        mine.read = true;
        let answer = loop {
            if mine.cut {
                break Poll::Ready(Some(Err(TEE_BUFFER_EXCEEDED.into())));
            }
            if let Some(chunk) = mine.chunks.pop_front() {
                mine.bytes -= chunk.len();
                *stall = None;
                break Poll::Ready(Some(Ok(chunk)));
            }
            if let Some(end) = end {
                break Poll::Ready(end.clone().map(Err));
            }
            let chunk = match next.take() {
                Some(chunk) => chunk,
                None => {
                    let source_now = source.as_mut().expect("it has not ended");
                    match source_now.poll_next_unpin(&mut context) {
                        Poll::Pending => break Poll::Pending,
                        Poll::Ready(Some(Ok(chunk))) => chunk,
                        Poll::Ready(last) => {
                            *end = Some(last.and_then(Result::err));
                            ended_source = source.take();
                            continue;
                        }
                    }
                }
            };
            if !chunk.is_empty() && other.bytes > 0 && other.bytes + chunk.len() > self.limit {
                // A half that somebody reads holds this one back. One that nobody has
                // touched, or not for a long time, is a copy that was forgotten.
                if other.read {
                    let stall = stall.get_or_insert_with(|| asyncrt::sleep(self.stall));
                    if stall.as_mut().poll(&mut context).is_pending() {
                        *next = Some(chunk);
                        break Poll::Pending;
                    }
                }
                other.close();
                other.cut = true;
            }
            *stall = None;
            if !other.closed {
                other.bytes += chunk.len();
                other.chunks.push_back(chunk.clone());
            }
            break Poll::Ready(Some(Ok(chunk)));
        };
        drop(state);
        drop(ended_source);
        if answer.is_ready() {
            self.wakers[1 - half].wake();
        }
        answer
    }
}

struct HttpTeeHalf(Arc<HttpTee>, usize);

impl futures_util::Stream for HttpTeeHalf {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll(self.1, context)
    }
}

impl Drop for HttpTeeHalf {
    fn drop(&mut self) {
        let source = {
            let mut state = self.0.state.lock().unwrap();
            state.halves[self.1].close();
            let last = state.halves.iter().all(|half| half.closed);
            last.then(|| (state.source.take(), state.stall.take()))
        };
        // With the last half the source ends, and its connection. Both hold a waker,
        // which holds the tee.
        drop(source);
        self.0.wakers[1 - self.1].wake();
    }
}

pub(crate) fn tee_http_stream(
    service: &Arc<HttpStreamService>,
    source: HttpTransferredStream,
) -> Result<(u64, u64), &'static str> {
    tee_http_stream_within(service, source, tee_buffer_bytes(), TEE_STALL)
}

fn tee_http_stream_within(
    service: &Arc<HttpStreamService>,
    source: HttpTransferredStream,
    limit: usize,
    stall: std::time::Duration,
) -> Result<(u64, u64), &'static str> {
    let tee = Arc::new(HttpTee {
        state: std::sync::Mutex::new(HttpTeeState {
            source: Some(source),
            end: None,
            next: None,
            halves: Default::default(),
            stall: None,
        }),
        wakers: Default::default(),
        limit,
        stall,
    });
    let half = |half| {
        let half = HttpTeeHalf(tee.clone(), half);
        service.register_source(HttpStreamSource::Stream(Box::pin(half)))
    };
    let first = half(0).ok_or(HTTP_STREAM_REGISTRATION_CLOSED)?;
    let Some(second) = half(1) else {
        service.cancel_source(first);
        return Err(HTTP_STREAM_REGISTRATION_CLOSED);
    };
    Ok((first, second))
}

/// What the reader of a body gets after the `AbortSignal` of its call has ended it. The
/// harness gives the reason of the signal in its place.
pub(crate) const BODY_ABORTED: &str = "the body was ended by an AbortSignal";

/// The body of an answer whose call had an `AbortSignal`.
///
/// The abort drops the source, and its connection, at once. Whoever holds the body then can
/// be a client that reads nothing, or the slower half of a `tee()`, and would not ask for the
/// next part for a long time. workerd has `AbortableInputStream` for this.
struct AbortableBody {
    state: std::sync::Mutex<AbortableState>,
    waker: futures_util::task::AtomicWaker,
}

enum AbortableState {
    Open(HttpTransferredStream),
    Aborted,
    Ended,
}

impl AbortableBody {
    fn abort(&self) {
        // The destructor of the source can enter this module again, so it runs after the lock.
        let source = {
            let mut state = self.state.lock().unwrap();
            match *state {
                AbortableState::Open(_) => std::mem::replace(&mut *state, AbortableState::Aborted),
                AbortableState::Aborted | AbortableState::Ended => return,
            }
        };
        drop(source);
        self.waker.wake();
    }
}

struct AbortableReader {
    body: Arc<AbortableBody>,
    service: std::sync::Weak<HttpStreamService>,
    stream_id: u64,
}

impl futures_util::Stream for AbortableReader {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        self.body.waker.register(context.waker());
        let mut state = self.body.state.lock().unwrap();
        let answer = match &mut *state {
            AbortableState::Open(source) => source.poll_next_unpin(context),
            AbortableState::Aborted => Poll::Ready(Some(Err(BODY_ABORTED.into()))),
            AbortableState::Ended => Poll::Ready(None),
        };
        let ended = matches!(answer, Poll::Ready(None | Some(Err(_))))
            .then(|| std::mem::replace(&mut *state, AbortableState::Ended));
        drop(state);
        drop(ended);
        answer
    }
}

impl Drop for AbortableReader {
    fn drop(&mut self) {
        if let Some(service) = self.service.upgrade() {
            let body = service.abortable.lock().unwrap().remove(&self.stream_id);
            drop(body);
        }
    }
}

impl HttpStreamService {
    /// Put `source` behind a stream that [`Self::abort_body`] can end.
    pub(crate) fn register_abortable(
        self: &Arc<Self>,
        source: HttpTransferredStream,
    ) -> Option<u64> {
        let stream_id = NEXT_HTTP_STREAM_ID.fetch_add(1, Ordering::Relaxed);
        let body = Arc::new(AbortableBody {
            state: std::sync::Mutex::new(AbortableState::Open(source)),
            waker: Default::default(),
        });
        let reader = AbortableReader {
            body: body.clone(),
            service: Arc::downgrade(self),
            stream_id,
        };
        self.abortable.lock().unwrap().insert(stream_id, body);
        self.register(stream_id, HttpStreamSource::Stream(Box::pin(reader)), None)
            .then_some(stream_id)
    }

    /// End a body for its `AbortSignal`. One that has ended already stays as it is.
    pub(crate) fn abort_body(&self, stream_id: u64) {
        let body = self.abortable.lock().unwrap().remove(&stream_id);
        if let Some(body) = body {
            body.abort();
        }
    }

    pub(crate) fn is_abortable(&self, stream_id: u64) -> bool {
        self.abortable.lock().unwrap().contains_key(&stream_id)
    }
}

/// Hand a request body to the isolate as a stream rather than as bytes.
/// The returned id names the stream for `__http_stream_read`, so the
/// Worker pulls each chunk off the socket as it asks for it and the host
/// never holds the whole body.
pub fn register_body_stream(stream: HttpChunkStream) -> Result<u64, String> {
    register_http_stream(HttpStreamSource::Stream(stream))
        .ok_or_else(|| HTTP_STREAM_REGISTRATION_CLOSED.to_string())
}

#[cfg(all(test, not(celld_internal_tests)))]
mod abortable_tests {
    use super::*;

    type Source = tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>;

    fn abortable() -> (Source, Arc<HttpStreamService>, u64) {
        let service = http_stream_service();
        let (source, receiver) = tokio::sync::mpsc::channel(4);
        let id = service.register_source(HttpStreamSource::Receiver(receiver));
        let whole = service.checkout_transfer(id.unwrap(), None).ok().unwrap();
        let id = service.register_abortable(whole).unwrap();
        (source, service, id)
    }

    fn run(test: impl std::future::Future<Output = ()>) {
        asyncrt::unit_test_runtime()
            .block_on(async { asyncrt::timeout(std::time::Duration::from_secs(20), test).await })
            .expect("it hangs");
    }

    #[test]
    fn an_abort_drops_the_source_of_a_body_that_nobody_polls() {
        run(async {
            let (source, service, id) = abortable();
            source.send(Ok(vec![1])).await.unwrap();
            let mut held = service.checkout_transfer(id, None).ok().unwrap();
            service.abort_body(id);
            assert!(source.is_closed());
            assert!(!service.is_abortable(id));
            assert_eq!(held.next().await, Some(Err(BODY_ABORTED.into())));
            assert_eq!(held.next().await, None);
        });
    }

    #[test]
    fn an_abort_ends_a_read_that_waits_and_both_halves_of_a_tee() {
        run(async {
            let (source, service, id) = abortable();
            // The read is polled first, so it waits when the abort comes.
            let read = http_stream_read(service.clone(), id);
            let (read, ()) = tokio::join!(read, async { service.abort_body(id) });
            assert_eq!(read, Err(BODY_ABORTED.into()));
            assert!(source.is_closed());

            let (source, service, id) = abortable();
            let whole = service.checkout_transfer(id, None).ok().unwrap();
            let halves = tee_http_stream(&service, whole).unwrap();
            service.abort_body(id);
            assert!(source.is_closed());
            for half in [halves.0, halves.1] {
                let read = http_stream_read(service.clone(), half).await;
                assert_eq!(read, Err(BODY_ABORTED.into()));
            }
        });
    }

    #[test]
    fn an_abort_after_the_end_does_nothing_and_nothing_is_kept() {
        run(async {
            let (source, service, id) = abortable();
            source.send(Ok(vec![1])).await.unwrap();
            drop(source);
            let read = || http_stream_read(service.clone(), id);
            assert_eq!(read().await, Ok(Some(vec![1])));
            assert_eq!(read().await, Ok(None));
            assert!(!service.is_abortable(id));
            service.abort_body(id);

            // Nor of a body that is cancelled before its end.
            let (source, service, id) = abortable();
            service.cancel_source(id);
            assert!(source.is_closed() && !service.is_abortable(id));
        });
    }
}

#[cfg(all(test, not(celld_internal_tests)))]
mod tee_tests {
    use super::*;
    use std::time::Duration;

    type Source = tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>;

    /// Two halves of a source, with room for 100 bytes.
    fn halves(stall: Duration) -> (Source, HttpTransferredStream, HttpTransferredStream) {
        let service = http_stream_service();
        let (source, receiver) = tokio::sync::mpsc::channel(100);
        let id = service.register_source(HttpStreamSource::Receiver(receiver));
        let whole = service.checkout_transfer(id.unwrap(), None).ok().unwrap();
        let ids = tee_http_stream_within(&service, whole, 100, stall).unwrap();
        let half = |id| service.checkout_transfer(id, None).ok().unwrap();
        (source, half(ids.0), half(ids.1))
    }

    fn run(test: impl std::future::Future<Output = ()>) {
        asyncrt::unit_test_runtime()
            .block_on(async { asyncrt::timeout(Duration::from_secs(20), test).await })
            .expect("it hangs");
    }

    async fn rest(half: &mut HttpTransferredStream) -> Result<usize, String> {
        let mut size = 0;
        while let Some(chunk) = half.next().await {
            size += chunk?.len();
        }
        Ok(size)
    }

    async fn send(source: Source, chunks: usize) {
        for _ in 0..chunks {
            source.send(Ok(vec![7; 40])).await.unwrap();
        }
    }

    #[test]
    fn the_faster_half_waits_for_one_that_somebody_reads() {
        run(async {
            let (source, mut fast, mut slow) = halves(Duration::from_secs(60));
            send(source, 10).await;
            slow.next().await.unwrap().unwrap();
            let mut fast = asyncrt::spawn(async move { rest(&mut fast).await });
            let early = asyncrt::timeout(Duration::from_millis(200), &mut fast).await;
            assert!(early.is_err(), "more waits than there is room for");
            assert_eq!(rest(&mut slow).await, Ok(360));
            assert_eq!(fast.await.unwrap(), Ok(400));
        });
    }

    #[test]
    fn a_half_that_stops_is_cut_after_its_time() {
        run(async {
            let (source, mut fast, mut slow) = halves(Duration::from_millis(300));
            send(source, 10).await;
            slow.next().await.unwrap().unwrap();
            assert_eq!(rest(&mut fast).await, Ok(400));
            assert_eq!(rest(&mut slow).await, Err(TEE_BUFFER_EXCEEDED.into()));
        });
    }

    #[test]
    fn a_half_that_nobody_touched_is_cut_at_once() {
        run(async {
            let (source, mut fast, mut never) = halves(Duration::from_secs(60));
            send(source, 10).await;
            assert_eq!(rest(&mut fast).await, Ok(400));
            assert_eq!(rest(&mut never).await, Err(TEE_BUFFER_EXCEEDED.into()));
        });
    }

    /// One half reads all of a body of these chunks, and then the other one does. That one
    /// has read the first chunk before, if it has `begun`.
    async fn one_after_the_other(
        chunks: &[usize],
        begun: bool,
        second_first: bool,
    ) -> [Result<usize, String>; 2] {
        let (source, mut one, mut two) = halves(Duration::from_millis(100));
        if second_first {
            std::mem::swap(&mut one, &mut two);
        }
        for size in chunks {
            source.send(Ok(vec![7; *size])).await.unwrap();
        }
        drop(source);
        let mut read = 0;
        if begun {
            read = two.next().await.unwrap().unwrap().len();
        }
        let first = rest(&mut one).await;
        [first, rest(&mut two).await.map(|size| read + size)]
    }

    /// The end of the body is no more data, also when no byte more has room.
    #[test]
    fn a_body_of_exactly_the_limit_can_be_read_one_half_after_the_other() {
        run(async {
            for second_first in [false, true] {
                for chunks in [&[60, 40][..], &[100], &[0, 100], &[60, 40, 0]] {
                    let read = one_after_the_other(chunks, false, second_first).await;
                    assert_eq!(read, [Ok(100), Ok(100)], "{chunks:?}, {second_first}");
                }
                // Of these the first chunk does not wait.
                let read = one_after_the_other(&[30, 60, 40], true, second_first).await;
                assert_eq!(read, [Ok(130), Ok(130)], "{second_first}");
            }
        });
    }

    #[test]
    fn a_half_is_cut_only_by_a_chunk_that_does_not_fit() {
        run(async {
            let cut = || Err(TEE_BUFFER_EXCEEDED.to_string());
            for second_first in [false, true] {
                for (chunks, begun, size) in [
                    // One byte more, and a last chunk that goes over the limit.
                    (&[60, 40, 1][..], false, 101),
                    (&[60, 41], false, 101),
                    (&[80, 40], false, 120),
                    (&[30, 60, 40, 1], true, 131),
                    (&[30, 80, 40], true, 150),
                ] {
                    let read = one_after_the_other(chunks, begun, second_first).await;
                    assert_eq!(
                        read,
                        [Ok(size), cut()],
                        "{chunks:?}, {begun}, {second_first}"
                    );
                }
            }
        });
    }

    /// It would not fit however long the other half waits.
    #[test]
    fn a_chunk_above_the_limit_waits_alone() {
        run(async {
            for begun in [false, true] {
                let read = one_after_the_other(&[10, 150][1 - usize::from(begun)..], begun, false);
                let size = 150 + 10 * usize::from(begun);
                assert_eq!(read.await, [Ok(size), Ok(size)], "{begun}");
            }
            // An empty chunk needs no room.
            let read = one_after_the_other(&[150, 0], false, false);
            assert_eq!(read.await, [Ok(150), Ok(150)]);
        });
    }

    /// The chunk that did not fit is there for the half that stays, whichever goes.
    #[test]
    fn a_half_that_goes_takes_no_chunk_with_it() {
        run(async {
            for fast_goes in [false, true] {
                let (source, mut fast, mut slow) = halves(Duration::from_secs(60));
                send(source, 4).await;
                slow.next().await.unwrap().unwrap();
                for _ in 0..3 {
                    fast.next().await.unwrap().unwrap();
                }
                assert!(futures_util::poll!(fast.next()).is_pending());
                let left = match fast_goes {
                    true => {
                        drop(fast);
                        rest(&mut slow).await
                    }
                    false => {
                        drop(slow);
                        rest(&mut fast).await
                    }
                };
                assert_eq!(left, Ok(if fast_goes { 120 } else { 40 }), "{fast_goes}");
            }
        });
    }

    #[test]
    fn an_error_reaches_both_after_the_bytes_before_it() {
        run(async {
            let (source, mut one, mut two) = halves(Duration::from_secs(60));
            source.send(Ok(vec![7; 40])).await.unwrap();
            source.send(Err("cut".into())).await.unwrap();
            for half in [&mut one, &mut two] {
                assert_eq!(half.next().await.unwrap().unwrap().len(), 40);
                assert_eq!(half.next().await, Some(Err("cut".into())));
            }
        });
    }

    #[test]
    fn a_half_goes_on_without_the_other_and_the_last_ends_the_source() {
        run(async {
            let (source, mut one, mut two) = halves(Duration::from_secs(60));
            // `two` asked last, so only its waker is new, and then it goes.
            let first = asyncrt::spawn(async move { (one.next().await, one) });
            asyncrt::sleep(Duration::from_millis(50)).await;
            assert!(futures_util::poll!(two.next()).is_pending());
            drop(two);
            source.send(Ok(vec![7; 40])).await.unwrap();
            let (chunk, one) = first.await.unwrap();
            assert_eq!(chunk.unwrap().unwrap().len(), 40);
            assert!(!source.is_closed());
            drop(one);
            source.closed().await;
        });
    }
}
