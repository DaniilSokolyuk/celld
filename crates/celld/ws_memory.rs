// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What the WebSockets of a node may hold of its memory.
//!
//! `send()` of a Worker does not wait, so the messages for a client that does
//! not read collect in the host. A message from a client collects too, until its
//! last fragment came. Three limits end a socket, and never another one's
//! frames, instead of the process:
//!
//! - One message has at most 32 MiB, as on Cloudflare: 1009.
//! - The messages that wait for one client have at most 32 MiB: 1011. A single
//!   message is taken whatever its size when nothing else waits.
//! - All sockets together have a quarter of the memory of the node: 1013. A
//!   socket goes that waits for its peer for ten seconds, or else the one
//!   that holds the most.
//!
//! A frame that waits for the output gate is not here yet. The gate gives it to
//! the queue when the write before it is durable, and only then it counts. A
//! socket that is over gets no new one.
//!
//! The limits and their codes follow Cello (ryuzcorp/cello), and the queue that
//! ends its socket follows finitecomputer/celld. The total is ours.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;

use crate::asyncrt;
use crate::ws_registry::WsOut;

/// The largest message, in one frame or in many.
pub const WS_MESSAGE_MAX_BYTES: usize = 32 << 20;
/// The most that waits for one peer.
const QUEUE_MAX_BYTES: usize = 32 << 20;
/// What a frame costs beside its payload, so that empty frames count.
const FRAME_BYTES: usize = 64;
/// A peer that this node waited for this long is the first to go.
const STALLED_MS: u64 = 10_000;

/// The limit that ended a socket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WsLimit {
    Message,
    Queue,
    Node,
}

impl WsLimit {
    pub fn code(self) -> u16 {
        match self {
            Self::Message => 1009,
            Self::Queue => 1011,
            Self::Node => 1013,
        }
    }

    pub fn reason(self) -> &'static str {
        match self {
            Self::Message => "message is larger than 32 MiB",
            Self::Queue => "more than 32 MiB wait for the client",
            Self::Node => "the sockets of this node hold too much memory",
        }
    }
}

/// The account of a node: every socket, and what they hold together.
pub(crate) struct WsLedger {
    budget: usize,
    held: AtomicUsize,
    sockets: Mutex<HashMap<u64, Weak<WsAccount>>>,
    /// One at a time chooses who goes, or two would each end a socket for the
    /// same bytes.
    choosing: Mutex<()>,
}

impl WsLedger {
    pub(crate) fn new(budget: usize) -> Arc<Self> {
        Arc::new(Self {
            budget,
            held: AtomicUsize::new(0),
            sockets: Mutex::default(),
            choosing: Mutex::new(()),
        })
    }

    /// The queue of the messages for the peer of the socket `id`.
    pub(crate) fn queue(self: &Arc<Self>, id: u64, scope: &str) -> (WsSender, WsReceiver) {
        let account = Arc::new(WsAccount {
            id,
            scope: scope.to_owned(),
            ledger: self.clone(),
            held: Mutex::default(),
            write_waits: AtomicU64::new(0),
            read_waits: AtomicU64::new(0),
            queued: tokio::sync::Notify::new(),
            ended: CancellationToken::new(),
        });
        let entry = Arc::downgrade(&account);
        self.sockets.lock().unwrap().insert(id, entry);
        (WsSender(account.clone()), WsReceiver(account))
    }

    fn make_room(&self) {
        if self.held.load(Ordering::Acquire) <= self.budget {
            return;
        }
        let _choosing = self.choosing.lock().unwrap();
        // Not under the lock of the map: the last owner of an account takes it.
        let accounts: Vec<_> = {
            let sockets = self.sockets.lock().unwrap();
            sockets.values().filter_map(Weak::upgrade).collect()
        };
        while self.held.load(Ordering::Acquire) > self.budget {
            let now = asyncrt::mono_ms();
            let most = accounts
                .iter()
                .map(|account| (account.claim(now), account))
                .filter(|((_, bytes), _)| *bytes > 0)
                .max_by_key(|(claim, _)| *claim);
            let Some((_, account)) = most else { return };
            account.end(WsLimit::Node);
        }
    }
}

#[derive(Default)]
struct Held {
    queue: VecDeque<WsOut>,
    /// The bytes in `queue`, of the frame that is on its way to the peer, and of
    /// the message that comes from it.
    waiting: usize,
    writing: usize,
    reading: usize,
    limit: Option<WsLimit>,
    /// How much of the frame on its way was left to the writer at the limit.
    cut: usize,
    close_taken: bool,
    /// No frame comes any more, or nobody takes one.
    sender_gone: bool,
    receiver_gone: bool,
}

impl Held {
    fn bytes(&self) -> usize {
        self.waiting + self.writing + self.reading
    }

    /// Forget everything, and say how much it was.
    fn clear(&mut self) -> usize {
        let bytes = self.bytes();
        self.queue = VecDeque::new();
        (self.waiting, self.writing, self.reading) = (0, 0, 0);
        bytes
    }

    fn over(&self) -> bool {
        self.limit.is_some() || self.receiver_gone
    }
}

/// What one socket holds.
pub struct WsAccount {
    id: u64,
    scope: String,
    ledger: Arc<WsLedger>,
    held: Mutex<Held>,
    /// Since when the transport waits for the peer, and zero while it does not.
    /// Only the transport knows: a frame can also wait for its writer, and a
    /// message for the cell that takes it, and that is the work of this node.
    write_waits: AtomicU64,
    read_waits: AtomicU64,
    queued: tokio::sync::Notify,
    ended: CancellationToken,
}

impl WsAccount {
    /// How good this socket is to end: a stalled one first, then the largest.
    fn claim(&self, now: u64) -> (bool, usize) {
        let held = self.held.lock().unwrap();
        let stalled = |since: &AtomicU64| {
            let since = since.load(Ordering::Relaxed);
            since != 0 && now.saturating_sub(since) > STALLED_MS
        };
        let stalled = (held.writing > 0 && stalled(&self.write_waits))
            || (held.reading > 0 && stalled(&self.read_waits));
        (stalled, held.bytes())
    }

    /// End the socket. What it holds is given back at once.
    pub fn end(&self, limit: WsLimit) {
        let bytes = {
            let mut held = self.held.lock().unwrap();
            if held.over() {
                return;
            }
            held.limit = Some(limit);
            held.cut = held.writing;
            held.clear()
        };
        self.ledger.held.fetch_sub(bytes, Ordering::AcqRel);
        self.ended.cancel();
        self.queued.notify_one();
        tracing::warn!(
            ws_id = self.id,
            scope = %self.scope,
            code = limit.code(),
            held_bytes = bytes,
            reason = limit.reason(),
            "closed a WebSocket at a memory limit"
        );
    }

    pub fn limit(&self) -> Option<WsLimit> {
        self.held.lock().unwrap().limit
    }

    /// Wait until a limit ends the socket.
    pub async fn ended(&self) {
        self.ended.cancelled().await;
    }

    /// Wait until a limit ended the socket and its peer had the time to take the
    /// frame on its way and the close. A frame above 1 MiB gets none: its memory is
    /// what the limit is about.
    pub async fn abandoned(&self) {
        self.ended.cancelled().await;
        if self.held.lock().unwrap().cut <= (1 << 20) + FRAME_BYTES {
            asyncrt::sleep(std::time::Duration::from_secs(5)).await;
        }
    }

    /// Whether the transport waits for the peer to take what is on its way.
    fn waits_to_write(&self, waits: bool) {
        Self::waits(&self.write_waits, waits);
    }

    /// Whether the transport waits for the peer to send more.
    fn waits_to_read(&self, waits: bool) {
        Self::waits(&self.read_waits, waits);
    }

    fn waits(since: &AtomicU64, waits: bool) {
        if !waits {
            since.store(0, Ordering::Relaxed);
        } else if since.load(Ordering::Relaxed) == 0 {
            since.store(asyncrt::mono_ms().max(1), Ordering::Relaxed);
        }
    }

    /// The message from the peer holds `bytes` now. False when the socket is over.
    pub fn reading(&self, bytes: usize) -> bool {
        {
            let mut held = self.held.lock().unwrap();
            if held.over() {
                return false;
            }
            let before = std::mem::replace(&mut held.reading, bytes);
            self.ledger.held.fetch_add(bytes, Ordering::AcqRel);
            self.ledger.held.fetch_sub(before, Ordering::AcqRel);
        }
        self.ledger.make_room();
        self.limit().is_none()
    }

    fn push(&self, out: WsOut) {
        let (payload, close) = match &out {
            WsOut::Text(text) => (text.len(), false),
            WsOut::Binary(data) => (data.len(), false),
            WsOut::Close(_, reason) => (reason.len(), true),
        };
        let bytes = FRAME_BYTES + payload;
        let full = {
            let mut held = self.held.lock().unwrap();
            if held.over() {
                return;
            }
            let before = held.waiting + held.writing;
            // A close ends the queue itself, and keeps its own code.
            let full = !close && before > 0 && before + bytes > QUEUE_MAX_BYTES;
            if !full {
                held.queue.push_back(out);
                held.waiting += bytes;
                self.ledger.held.fetch_add(bytes, Ordering::AcqRel);
            }
            full
        };
        if full {
            self.end(WsLimit::Queue);
        } else {
            self.queued.notify_one();
            self.ledger.make_room();
        }
    }

    /// The next frame, if one is there. The one before it is with the peer.
    fn pop(&self) -> Option<WsOut> {
        let mut held = self.held.lock().unwrap();
        let done = std::mem::take(&mut held.writing);
        self.ledger.held.fetch_sub(done, Ordering::AcqRel);
        let out = held.queue.pop_front()?;
        held.writing = FRAME_BYTES
            + match &out {
                WsOut::Text(text) => text.len(),
                WsOut::Binary(data) => data.len(),
                WsOut::Close(_, reason) => reason.len(),
            };
        held.waiting -= held.writing;
        Some(out)
    }
}

impl Drop for WsAccount {
    fn drop(&mut self) {
        let mut sockets = self.ledger.sockets.lock().unwrap();
        // A later socket can have the same id.
        if sockets
            .get(&self.id)
            .is_some_and(|entry| entry.strong_count() == 0)
        {
            sockets.remove(&self.id);
        }
    }
}

/// The end of the registry: it puts the frames in.
pub struct WsSender(Arc<WsAccount>);

impl WsSender {
    pub(crate) fn send(&self, out: WsOut) {
        self.0.push(out);
    }

    pub(crate) fn is_over(&self) -> bool {
        self.0.limit().is_some()
    }
}

impl Drop for WsSender {
    fn drop(&mut self) {
        self.0.held.lock().unwrap().sender_gone = true;
        self.0.queued.notify_one();
    }
}

/// The end of the task that writes to the peer.
pub struct WsReceiver(Arc<WsAccount>);

impl WsReceiver {
    pub fn account(&self) -> &Arc<WsAccount> {
        &self.0
    }

    /// The next frame. `None` when no other comes. At a limit, the close that
    /// says so takes the place of all that waited.
    pub async fn recv(&mut self) -> Option<WsOut> {
        loop {
            if let Some(out) = self.0.pop() {
                return Some(out);
            }
            {
                let mut held = self.0.held.lock().unwrap();
                if let Some(limit) = held.limit {
                    let taken = std::mem::replace(&mut held.close_taken, true);
                    return (!taken).then(|| WsOut::Close(limit.code(), limit.reason().into()));
                }
                if held.sender_gone && held.queue.is_empty() {
                    return None;
                }
            }
            self.0.queued.notified().await;
        }
    }

    /// A frame that is there already.
    pub fn try_recv(&mut self) -> Option<WsOut> {
        self.0.pop()
    }
}

impl Drop for WsReceiver {
    fn drop(&mut self) {
        let bytes = {
            let mut held = self.0.held.lock().unwrap();
            held.receiver_gone = true;
            held.clear()
        };
        self.0.ledger.held.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// One half of the transport of a socket. It tells the account while it waits
/// for the peer.
pub struct Peer<T> {
    stream: T,
    account: Arc<WsAccount>,
}

impl<T> Peer<T> {
    pub fn new(stream: T, account: Arc<WsAccount>) -> Self {
        Self { stream, account }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Peer<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let read = Pin::new(&mut self.stream).poll_read(cx, buffer);
        self.account.waits_to_read(read.is_pending());
        read
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Peer<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, data);
        self.account.waits_to_write(written.is_pending());
        written
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, data);
        self.account.waits_to_write(written.is_pending());
        written
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
