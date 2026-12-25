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
//! A socket that a limit ended still has the frame on its way for a moment, so that
//! its peer can hear the close behind it. That frame counts too, and is the first to go
//! when the sockets need the room.
//!
//! A frame that waits for the output gate is not here yet. The gate gives it to
//! the queue when the write before it is durable, and only then it counts. A
//! socket that is over gets no new one.
//!
//! A socket that the application only passed on has no `send()` that could not wait. The
//! node reads from one side only while little waits for the other one, so a client that
//! does not read holds back the server. What waits for the output gate, or for the client
//! to have its connection, counts here too.
//!
//! The limits and their codes follow Cello (ryuzcorp/cello), and the queue that
//! ends its socket follows finitecomputer/celld. The total is ours.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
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
/// The largest frame that an ended socket may still send.
const LAST_FRAME_MAX_BYTES: usize = (1 << 20) + FRAME_BYTES;
/// The most that waits for one peer before the other side of a passed on socket is read.
const PASSED_ON_BYTES: usize = 1 << 20;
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

/// What a frame holds.
fn cost(out: &WsOut) -> usize {
    FRAME_BYTES
        + match out {
            WsOut::Text(text) => text.len(),
            WsOut::Binary(data) => data.len(),
            WsOut::Close(_, reason) => reason.len(),
        }
}

/// One side of a socket that the application passed on.
#[derive(Default)]
struct Side {
    /// What the application has sent and the peer has not taken, wherever it waits.
    waiting: AtomicUsize,
    /// The peer takes nothing any more.
    gone: AtomicBool,
    taken: tokio::sync::Notify,
}

impl Side {
    fn take(&self, bytes: usize) {
        // The host closes a socket without the application, and that was never added.
        let less = |waiting: usize| Some(waiting.saturating_sub(bytes));
        let _ = (self.waiting).fetch_update(Ordering::AcqRel, Ordering::Acquire, less);
        self.taken.notify_waiters();
    }

    fn leave(&self) {
        self.gone.store(true, Ordering::Release);
        self.taken.notify_waiters();
    }
}

/// The account of a node: every socket, and what they hold together.
pub(crate) struct WsLedger {
    budget: usize,
    held: AtomicUsize,
    sockets: Mutex<HashMap<u64, Weak<WsAccount>>>,
    /// The sides of the passed on sockets, each with the id of the other one.
    sides: Mutex<HashMap<u64, (u64, Arc<Side>)>>,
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
            sides: Mutex::default(),
            choosing: Mutex::new(()),
        })
    }

    /// What comes from one of these sockets goes to the other one, both ways.
    pub(crate) fn join(&self, one: u64, other: u64) {
        for (id, other) in [(one, other), (other, one)] {
            let side = Arc::<Side>::default();
            let entry = (other, side.clone());
            self.sides.lock().unwrap().insert(id, entry);
            let account = self
                .sockets
                .lock()
                .unwrap()
                .get(&id)
                .and_then(Weak::upgrade);
            if let Some(account) = account {
                let _ = account.side.set(side);
            }
        }
    }

    /// The application has sent `out` to the peer of the socket `id`.
    pub(crate) fn sent(&self, id: u64, out: &WsOut) {
        if let Some((_, side)) = self.sides.lock().unwrap().get(&id) {
            side.waiting.fetch_add(cost(out), Ordering::AcqRel);
        }
    }

    /// The socket `id` is over.
    pub(crate) fn leave(&self, id: u64) {
        let side = self.sides.lock().unwrap().remove(&id);
        if let Some((_, side)) = side {
            side.leave();
        }
    }

    /// The other end of the conversation of a passed on socket.
    pub(crate) fn other_end(&self, id: u64) -> Option<u64> {
        self.sides.lock().unwrap().get(&id).map(|(other, _)| *other)
    }

    fn other_side(&self, id: u64) -> Option<Arc<Side>> {
        let sides = self.sides.lock().unwrap();
        let (other, _) = sides.get(&id)?;
        sides.get(other).map(|(_, side)| side.clone())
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
            side: OnceLock::new(),
            ended: CancellationToken::new(),
            given_up: CancellationToken::new(),
        });
        let entry = Arc::downgrade(&account);
        self.sockets.lock().unwrap().insert(id, entry);
        if let Some((_, side)) = self.sides.lock().unwrap().get(&id) {
            let _ = account.side.set(side.clone());
        }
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
                .filter(|((_, _, bytes), _)| *bytes > 0)
                .max_by_key(|(claim, _)| *claim);
            let Some((_, account)) = most else { return };
            if account.limit().is_some() {
                account.give_up();
            } else {
                account.end(WsLimit::Node);
            }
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
    /// Set when the application passed the socket on.
    side: OnceLock<Arc<Side>>,
    ended: CancellationToken,
    /// The frame on its way when the socket ended is not worth its memory.
    given_up: CancellationToken,
}

impl WsAccount {
    /// How good this socket is to end: one that is over and still sends first, then a
    /// stalled one, then the largest.
    fn claim(&self, now: u64) -> (bool, bool, usize) {
        let held = self.held.lock().unwrap();
        let stalled = |since: &AtomicU64| {
            let since = since.load(Ordering::Relaxed);
            since != 0 && now.saturating_sub(since) > STALLED_MS
        };
        let stalled = (held.writing > 0 && stalled(&self.write_waits))
            || (held.reading > 0 && stalled(&self.read_waits));
        (held.limit.is_some(), stalled, held.bytes())
    }

    /// End the socket. What it holds is given back at once, but for a small frame on
    /// its way: see `abandoned`.
    pub fn end(&self, limit: WsLimit) {
        let bytes = {
            let mut held = self.held.lock().unwrap();
            if held.over() {
                return;
            }
            held.limit = Some(limit);
            let last = held.writing;
            let bytes = held.clear();
            if last <= LAST_FRAME_MAX_BYTES {
                held.writing = last;
            } else {
                self.given_up.cancel();
            }
            self.ledger
                .held
                .fetch_sub(bytes - held.writing, Ordering::AcqRel);
            bytes
        };
        self.ended.cancel();
        self.queued.notify_one();
        if let Some(side) = self.side.get() {
            side.leave();
        }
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

    /// Wait until the other side of a passed on socket has room for one more message, or
    /// is gone.
    pub async fn other_side_has_room(&self) {
        let Some(other) = self.ledger.other_side(self.id) else {
            return;
        };
        loop {
            let mut taken = std::pin::pin!(other.taken.notified());
            // From here on no frame that is taken goes unheard.
            taken.as_mut().enable();
            let waiting = other.waiting.load(Ordering::Acquire);
            if waiting <= PASSED_ON_BYTES || other.gone.load(Ordering::Acquire) {
                return;
            }
            taken.await;
        }
    }

    /// Wait until a limit ends the socket.
    pub async fn ended(&self) {
        self.ended.cancelled().await;
    }

    /// Give up the frame that was on its way when the socket ended.
    fn give_up(&self) {
        let bytes = std::mem::take(&mut self.held.lock().unwrap().writing);
        self.ledger.held.fetch_sub(bytes, Ordering::AcqRel);
        self.given_up.cancel();
    }

    /// Wait until a limit ended the socket and its peer had the time to take the
    /// frame on its way and the close. A frame above 1 MiB gets none: its memory is
    /// what the limit is about. A smaller one has it until the sockets need the room.
    pub async fn abandoned(&self) {
        self.ended.cancelled().await;
        let grace = std::time::Duration::from_secs(5);
        let _ = asyncrt::timeout(grace, self.given_up.cancelled()).await;
        self.give_up();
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

    /// The message that was read goes to the instance. When that only passes it on, it
    /// comes back at once for the other side and counts there, and not twice.
    pub fn hand_over(&self) {
        if self.side.get().is_some() {
            let bytes = std::mem::take(&mut self.held.lock().unwrap().reading);
            self.ledger.held.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    fn push(&self, out: WsOut) {
        let close = matches!(out, WsOut::Close(..));
        let bytes = cost(&out);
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
        if let Some(side) = self.side.get() {
            side.take(done);
        }
        let out = held.queue.pop_front()?;
        held.writing = cost(&out);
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
        if let Some(side) = self.0.side.get() {
            side.leave();
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;

    fn frame(bytes: usize) -> WsOut {
        WsOut::Binary(vec![0; bytes])
    }

    fn held(ledger: &WsLedger) -> usize {
        ledger.held.load(Ordering::Acquire)
    }

    /// Clients that do not read leave a frame each at the limit, and many of them
    /// together were memory that the limit of the node did not see.
    #[test]
    fn the_last_frame_of_an_ended_socket_counts_and_goes_first() {
        asyncrt::unit_test_runtime().block_on(async {
            let ledger = WsLedger::new(8 * MIB);
            let ended: Vec<_> = (0..4)
                .map(|id| {
                    let (sender, mut receiver) = ledger.queue(id, "ended");
                    sender.send(frame(MIB));
                    assert!(receiver.try_recv().is_some(), "the frame is on its way");
                    receiver.account().end(WsLimit::Queue);
                    (sender, receiver)
                })
                .collect();
            assert_eq!(held(&ledger), 4 * (MIB + FRAME_BYTES));

            let (healthy, mut reader) = ledger.queue(9, "healthy");
            for _ in 0..7 {
                healthy.send(frame(MIB));
            }
            assert_eq!(reader.account().limit(), None);
            assert!(held(&ledger) <= 8 * MIB, "{}", held(&ledger));
            let gone = ended
                .iter()
                .filter(|(_, receiver)| receiver.account().given_up.is_cancelled())
                .count();
            assert_eq!(gone, 4, "7 MiB and the overhead leave no room for a frame");
            for (_, receiver) in &ended {
                receiver.account().abandoned().await;
            }
            while reader.try_recv().is_some() {}
            assert_eq!(held(&ledger), 0);
        });
    }

    /// With room for it, the frame goes out and the close follows.
    #[test]
    fn an_ended_socket_sends_its_last_frame_and_the_close() {
        asyncrt::unit_test_runtime().block_on(async {
            let ledger = WsLedger::new(8 * MIB);
            let (sender, mut receiver) = ledger.queue(1, "slow");
            sender.send(frame(MIB));
            sender.send(frame(MIB));
            assert!(receiver.try_recv().is_some());
            receiver.account().end(WsLimit::Queue);
            assert_eq!(held(&ledger), MIB + FRAME_BYTES);
            assert!(!receiver.account().given_up.is_cancelled());
            assert!(matches!(receiver.recv().await, Some(WsOut::Close(1011, _))));
            assert_eq!(held(&ledger), 0);
            assert!(receiver.recv().await.is_none());
        });
    }

    /// A large frame has no time after the limit.
    #[test]
    fn a_large_last_frame_goes_with_its_socket() {
        asyncrt::unit_test_runtime().block_on(async {
            let ledger = WsLedger::new(8 * MIB);
            let (sender, mut receiver) = ledger.queue(1, "slow");
            sender.send(frame(2 * MIB));
            assert!(receiver.try_recv().is_some());
            receiver.account().end(WsLimit::Queue);
            assert_eq!(held(&ledger), 0);
            receiver.account().abandoned().await;
        });
    }

    /// Whether the node would read the next message for the other side.
    fn has_room(account: &WsAccount) -> bool {
        let mut room = std::pin::pin!(account.other_side_has_room());
        let mut context = Context::from_waker(std::task::Waker::noop());
        std::future::Future::poll(room.as_mut(), &mut context).is_ready()
    }

    /// What the gate holds, and what waits for the connection of the client, holds back
    /// the server like what waits for the client itself.
    #[test]
    fn a_side_waits_for_all_that_the_other_one_has_not_taken() {
        let ledger = WsLedger::new(64 * MIB);
        let (_server, from_server) = ledger.queue(1, "");
        ledger.join(1, 2);
        let server = from_server.account();
        ledger.sent(2, &frame(MIB / 2));
        assert!(has_room(server));
        ledger.sent(2, &frame(MIB));
        assert!(!has_room(server), "no client is there yet");

        let (client, mut to_client) = ledger.queue(2, "");
        client.send(frame(MIB / 2));
        client.send(frame(MIB));
        assert!(to_client.try_recv().is_some());
        assert!(!has_room(server), "the first one is on its way");
        assert!(to_client.try_recv().is_some());
        assert!(!has_room(server), "the second one alone is over the limit");
        assert!(to_client.try_recv().is_none());
        assert!(has_room(server));

        ledger.sent(2, &frame(2 * MIB));
        assert!(!has_room(server));
        drop(to_client);
        assert!(has_room(server), "nobody takes it any more");
        ledger.leave(1);
        ledger.leave(2);
        assert!(ledger.sides.lock().unwrap().is_empty());
    }
}
