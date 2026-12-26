// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What large values may hold of the memory while they go through the node: the bodies of
//! public requests, and what a Worker sends to KV, D1 or a queue.
//!
//! Such a value is there several times: in the host, in the isolate of the Worker, in the
//! one of the cell, in SQLite and in the log. More of them at once bring no more work done,
//! only more copies, so the others wait, first come first served. A large one is not passed
//! by small ones, and nobody waits for longer than [`Rooms::wait`].
//!
//! There are four rooms, and no two of them can wait for each other:
//!
//! - `reading`, for a small body while its client sends it. It is there once.
//! - `working`, for the same body from then on. Who has this room waits for no other one,
//!   and `reading` is given back as soon as this one is there.
//! - `whole`, for a large body that a Worker collects: twice its size until it is there, and
//!   once from then on. A body that it reads as a stream
//!   takes none. Only the body of a public request waits here, and a request has one.
//! - `values`, for a call to a cell of KV, D1 or a queue. These cells call nobody.
//!
//! So a call inside of the node, to an object or another Worker, never waits: whoever made
//! it can have room already. The room is for the memory and not for the request. A handler
//! can run for minutes after it has read its body, so a small body gives its room back
//! after [`HOLD`].
//!
//! WebSockets have a ledger of their own (`ws_memory.rs`), because it ends a socket that
//! takes too much, and nobody can wait there. The windows of a recovery and the requests to
//! `/data/` have settings of their own.
//!
//! A request that waits has crossed the public gate, so a node that stops still gives it
//! its turn. The queue closes when the time for the handlers is over.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A body up to this size does not wait: it must not stand behind large ones.
pub const SMALL_BYTES: u64 = 4 << 10;

/// What the host holds of a body that the Worker reads as a stream, whatever its
/// length: a chunk, and what its connection has read ahead.
pub const STREAM_BYTES: u64 = 64 << 10;

/// A value from this size on takes room in `whole` or `values`.
pub const LARGE_BYTES: u64 = 1 << 20;

/// By then a body is in SQLite and its write is proved, or the handler does
/// something else.
pub const HOLD: Duration = Duration::from_secs(5);

/// A permit counts for this much.
const UNIT: u64 = 1 << 10;

/// Nothing has run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoRoom {
    /// The node stops, and takes no more.
    Closed,
    /// Others had the room for all the time that one waits.
    Busy,
}

/// Gives the room back when it goes.
pub type Taken = Option<OwnedSemaphorePermit>;

/// `None` without a limit.
struct Room(Option<(Arc<Semaphore>, u32)>);

impl Room {
    fn new(bytes: u64) -> Self {
        let most = Semaphore::MAX_PERMITS.min(u32::MAX as usize) as u64;
        let units = (bytes / UNIT).min(most) as u32;
        Self((units > 0).then(|| (Arc::new(Semaphore::new(units as usize)), units)))
    }

    /// Wait for room. A value that is larger than all of it takes all. Whoever stops
    /// waiting leaves the queue.
    async fn take(&self, bytes: u64, wait: Duration) -> Result<Taken, NoRoom> {
        let Some((room, all)) = &self.0 else {
            return Ok(None);
        };
        let units = u32::try_from(bytes.div_ceil(UNIT)).unwrap_or(u32::MAX);
        let room = room.clone().acquire_many_owned(units.min(*all));
        match crate::asyncrt::timeout(wait, room).await {
            Ok(room) => room.map(Some).map_err(|_| NoRoom::Closed),
            Err(_) => Err(NoRoom::Busy),
        }
    }

    fn close(&self) {
        if let Some((room, _)) = &self.0 {
            room.close();
        }
    }
}

pub struct BodyBudget {
    reading: Room,
    working: Room,
    whole: Room,
    wait: Duration,
}

fn wait_from_environment() -> anyhow::Result<Duration> {
    let wait = crate::env_vars::positive_or("CELLD_MEMORY_WAIT_MS", 30_000_u64)?;
    Ok(Duration::from_millis(wait))
}

impl BodyBudget {
    /// `working` in bytes, and the memory at which the node sheds.
    pub fn new(working: u64, shed: u64, wait: Duration) -> Self {
        let limited = |bytes| Room::new(if working == 0 { 0 } else { bytes });
        Self {
            reading: limited((shed / 8).max(working)),
            working: Room::new(working),
            whole: limited(shed / 2),
            wait,
        }
    }

    pub fn from_environment() -> anyhow::Result<Self> {
        let megabytes = crate::env_vars::optional::<u64>("CELLD_REQUEST_BODY_BUDGET_MB")?;
        let bytes = megabytes.map(|megabytes| megabytes.saturating_mul(1 << 20));
        let working = bytes.unwrap_or_else(crate::machine::request_body_bytes);
        let shed = crate::machine::room_bytes(0);
        Ok(Self::new(working, shed, wait_from_environment()?))
    }

    /// Room for a public request before any of its body is read. `bytes` is the length of
    /// a body that the host collects, and `None` stands for one that comes as a stream.
    pub async fn begin(self: &Arc<Self>, bytes: Option<u64>) -> Result<BodyTurn, NoRoom> {
        let turn = BodyTurn(Arc::new(Turn {
            budget: self.clone(),
            bytes: bytes.unwrap_or(STREAM_BYTES),
            taken: Mutex::default(),
        }));
        match bytes {
            None => turn.work().await?,
            Some(bytes) if bytes > SMALL_BYTES => {
                let reading = self.reading.take(bytes, self.wait).await?;
                turn.0.taken.lock().unwrap().reading = reading;
            }
            Some(_) => {}
        }
        Ok(turn)
    }

    /// Send away all that wait, and all that come. Those that have room keep it.
    pub fn close(&self) {
        for room in [&self.reading, &self.working, &self.whole] {
            room.close();
        }
    }
}

/// The rooms that a public request has. They are given back with its answer.
#[derive(Clone)]
pub struct BodyTurn(Arc<Turn>);

struct Turn {
    budget: Arc<BodyBudget>,
    bytes: u64,
    taken: Mutex<Rooms>,
}

#[derive(Default)]
struct Rooms {
    reading: Taken,
    working: Taken,
    whole: Taken,
}

impl BodyTurn {
    /// The host has all of a small body, or a stream begins.
    pub async fn work(&self) -> Result<(), NoRoom> {
        let Turn { budget, bytes, .. } = &*self.0;
        if *bytes <= SMALL_BYTES {
            return Ok(());
        }
        let working = budget.working.take(*bytes, budget.wait).await?;
        if working.is_none() {
            return Ok(());
        }
        {
            let mut taken = self.0.taken.lock().unwrap();
            taken.working = working;
            taken.reading = None;
        }
        let turn = Arc::downgrade(&self.0);
        crate::asyncrt::spawn(async move {
            crate::asyncrt::sleep(HOLD).await;
            if let Some(turn) = turn.upgrade() {
                turn.taken.lock().unwrap().working = None;
            }
        });
        Ok(())
    }

    /// The body goes to the Worker as this stream of the host.
    pub fn is_stream(&self, stream: u64) {
        let mut streams = STREAMS.lock().unwrap();
        streams.retain(|_, turn| turn.strong_count() > 0);
        streams.insert(stream, Arc::downgrade(&self.0));
    }
}

/// The streams of the public requests that run.
static STREAMS: LazyLock<Mutex<HashMap<u64, Weak<Turn>>>> = LazyLock::new(Mutex::default);

/// Wait until the Worker may collect a body of `bytes` from a stream of the host. `None`
/// for a stream that is not the body of a public request: it has no turn to wait for.
pub(crate) fn collect(
    stream: u64,
    bytes: u64,
) -> Option<impl std::future::Future<Output = Result<(), NoRoom>> + Send> {
    let turn = STREAMS.lock().unwrap().remove(&stream)?.upgrade()?;
    Some(async move {
        // It is there twice for a moment: as chunks and as one piece, or here and there.
        let budget = turn.budget.clone();
        let whole = budget.whole.take(bytes.saturating_mul(2), budget.wait);
        let whole = whole.await?;
        turn.taken.lock().unwrap().whole = whole;
        COLLECTING
            .lock()
            .unwrap()
            .insert(stream, Arc::downgrade(&turn));
        Ok(())
    })
}

/// The turns whose Worker collects a body from this stream now.
static COLLECTING: LazyLock<Mutex<HashMap<u64, Weak<Turn>>>> = LazyLock::new(Mutex::default);

/// The body is there, with so many bytes, and no longer twice. The rest of the room goes to
/// the next one, however long the handler still works.
pub(crate) fn collected(stream: u64, bytes: u64) {
    let turn = {
        let mut collecting = COLLECTING.lock().unwrap();
        let turn = collecting.remove(&stream);
        collecting.retain(|_, turn| turn.strong_count() > 0);
        turn
    };
    let Some(turn) = turn.and_then(|turn| turn.upgrade()) else {
        return;
    };
    let mut taken = turn.taken.lock().unwrap();
    if let Some(whole) = &mut taken.whole {
        let holds = usize::try_from(bytes.div_ceil(UNIT)).unwrap_or(usize::MAX);
        drop(whole.split(whole.num_permits().saturating_sub(holds)));
    }
}

/// The room for values on their way to KV, D1 and the queues.
static VALUES: LazyLock<(Room, Duration)> = LazyLock::new(|| {
    // The start of the node has reported a wrong value.
    let wait = wait_from_environment().unwrap_or(Duration::from_secs(30));
    (Room::new(crate::machine::room_bytes(0) / 4), wait)
});

/// Room for a call that carries so many bytes to a cell of the runtime.
pub(crate) async fn value(bytes: u64) -> Result<Taken, String> {
    if bytes < LARGE_BYTES {
        return Ok(None);
    }
    let (room, wait) = &*VALUES;
    let taken = room.take(bytes.saturating_mul(2), *wait).await;
    taken.map_err(|_| {
        format!(
            "this node had no memory for a value of {bytes} bytes for {} s, because other \
             large values take it; nothing ran",
            wait.as_secs()
        )
    })
}

/// Why a D1 batch cannot run on this node, before anything of it has run. Its values are
/// there about four times: in the Worker, in the call, in the cell, and in SQLite with the
/// log. A batch of 50 MB took up to 230 MB, and one of 100,000 short statements 150 MB.
pub(crate) fn refuse_batch(bytes: u64, statements: u64) -> Option<String> {
    refuse_batch_on(crate::machine::room_bytes(0), bytes, statements)
}

fn refuse_batch_on(shed: u64, bytes: u64, statements: u64) -> Option<String> {
    const STATEMENT_BYTES: u64 = 1_400;
    let texts = statements.saturating_mul(STATEMENT_BYTES);
    let needs = bytes.saturating_mul(4).saturating_add(texts);
    let has = shed / 10 * 7;
    (needs > has).then(|| {
        format!(
            "a batch of {statements} statements with {bytes} bytes needs about {} MB, and this \
             node has {} MB for one; nothing ran",
            needs >> 20,
            has >> 20
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_millis(200);

    fn budget() -> Arc<BodyBudget> {
        Arc::new(BodyBudget::new(100 << 10, 1 << 20, WAIT))
    }

    fn run(test: impl std::future::Future<Output = ()>) {
        crate::asyncrt::unit_test_runtime().block_on(test);
    }

    #[test]
    fn a_body_that_still_comes_keeps_its_room() {
        run(async {
            let budget = budget();
            // Reading has 128 KiB, and two slow clients take it.
            let slow = [
                budget.begin(Some(64 << 10)).await,
                budget.begin(Some(64 << 10)).await,
            ];
            assert!(slow.iter().all(Result::is_ok));
            assert_eq!(budget.begin(Some(8 << 10)).await.err(), Some(NoRoom::Busy));
            assert!(budget.begin(Some(SMALL_BYTES)).await.is_ok());
            // One has come whole. It works, and the next one is read meanwhile.
            slow[0].as_ref().unwrap().work().await.unwrap();
            let next = budget.begin(Some(64 << 10)).await.unwrap();
            assert_eq!(next.work().await, Err(NoRoom::Busy));
            drop(slow);
            assert_eq!(next.work().await, Ok(()));
        });
    }

    #[test]
    fn a_large_body_is_not_passed_by_small_ones() {
        run(async {
            let budget = budget();
            let first = budget.begin(Some(100 << 10)).await.unwrap();
            let mut whole = Box::pin(budget.begin(Some(128 << 10)));
            assert!(futures_util::poll!(&mut whole).is_pending());
            let mut small = Box::pin(budget.begin(Some(8 << 10)));
            assert!(futures_util::poll!(&mut small).is_pending());
            drop(first);
            drop(whole.await.unwrap());
            assert!(small.await.is_ok());
        });
    }

    #[test]
    fn who_stops_waiting_or_ends_leaves_the_room() {
        run(async {
            let budget = Arc::new(BodyBudget::new(1 << 20, 1 << 20, WAIT));
            let turn = budget.begin(None).await.unwrap();
            turn.is_stream(1_000_001);
            collect(1_000_001, 10 << 20).unwrap().await.unwrap();
            // A stream has one turn, and one of the inside has none.
            assert!(collect(1_000_001, 1).is_none() && collect(1_000_002, 1).is_none());
            let next = budget.begin(None).await.unwrap();
            next.is_stream(1_000_003);
            let waits = collect(1_000_003, 1 << 20).unwrap();
            assert_eq!(waits.await, Err(NoRoom::Busy));
            drop(turn);
            next.is_stream(1_000_003);
            assert_eq!(collect(1_000_003, 1 << 20).unwrap().await, Ok(()));
            budget.close();
            assert_eq!(
                budget.begin(Some(8 << 10)).await.err(),
                Some(NoRoom::Closed)
            );
        });
    }

    #[test]
    fn a_body_that_is_there_gives_the_room_of_its_second_copy_back() {
        run(async {
            // `whole` has 512 KiB. The first body takes all of it for a moment.
            let budget = Arc::new(BodyBudget::new(1 << 20, 1 << 20, WAIT));
            let (works, next) = (budget.begin(None).await, budget.begin(None).await);
            let (works, next) = (works.unwrap(), next.unwrap());
            works.is_stream(2_000_001);
            collect(2_000_001, 256 << 10).unwrap().await.unwrap();
            next.is_stream(2_000_002);
            let mut waits = Box::pin(collect(2_000_002, 128 << 10).unwrap());
            assert!(futures_util::poll!(&mut waits).is_pending());
            // The handler goes on with its body, and the next one does not wait for that.
            collected(2_000_001, 256 << 10);
            assert_eq!(waits.await, Ok(()));
            // What the first one still holds is not given away.
            let third = budget.begin(None).await.unwrap();
            third.is_stream(2_000_003);
            let waits = collect(2_000_003, 128 << 10).unwrap();
            assert_eq!(waits.await, Err(NoRoom::Busy));
            drop(works);
            third.is_stream(2_000_003);
            assert_eq!(collect(2_000_003, 128 << 10).unwrap().await, Ok(()));
        });
    }

    #[test]
    fn a_batch_that_does_not_fit_is_refused_by_the_memory_of_the_node() {
        // A container of 256 MiB and one of 1 GiB shed at four fifths.
        let (small, large) = ((256 << 20) / 5 * 4, (1 << 30) / 5 * 4);
        for (bytes, statements, on_small) in [
            (2_000_000, 1, true),
            (35_000_000, 35, true),
            (50_000_000, 50, false),
            (100_000 * 24, 100_000, true),
            (150_000 * 24, 150_000, false),
        ] {
            let refused = refuse_batch_on(small, bytes, statements);
            assert_eq!(refused.is_none(), on_small, "{refused:?}");
            assert_eq!(refuse_batch_on(large, bytes, statements), None);
        }
        let error = refuse_batch_on(small, 50_000_000, 50).unwrap();
        assert!(
            error.contains("50 statements with 50000000 bytes"),
            "{error}"
        );
        assert!(refuse_batch_on(small, u64::MAX, u64::MAX).is_some());
    }

    #[test]
    fn without_a_limit_nobody_waits() {
        run(async {
            let budget = Arc::new(BodyBudget::new(0, 1 << 20, WAIT));
            for _ in 0..10 {
                let turn = budget.begin(Some(1 << 20)).await.unwrap();
                std::mem::forget(turn);
            }
        });
    }
}
