// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What the bodies of public requests may hold of the memory while they go through
//! the node.
//!
//! A body is copied into the isolate of the Worker, into the one of the cell, into
//! SQLite and into the log. More clients at once bring no more writes, only more
//! copies, and so the others wait in a queue, first come first served. Their bodies
//! are not read meanwhile, and TCP holds the clients back.
//!
//! The room is for the memory and not for the request. A handler can run for
//! minutes after it has read its body, so a request gives its room back with its
//! answer, or after [`HOLD`], whichever is first.
//!
//! Requests between nodes take no part, or two nodes could wait for each other.
//!
//! A request that waits has crossed the public gate, so a node that stops still
//! gives it its turn. The queue closes when the time for the handlers is over.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A body up to this size does not wait: it must not stand behind large ones.
pub const SMALL_BYTES: u64 = 4 << 10;

/// What the host holds of a body that the Worker reads as a stream, whatever its
/// length: a chunk, and what its connection has read ahead.
pub const STREAM_BYTES: u64 = 64 << 10;

/// By then a body is in SQLite and its write is proved, or the handler does
/// something else.
pub const HOLD: Duration = Duration::from_secs(5);

/// A permit counts for this much.
const UNIT: u64 = 1 << 10;

pub struct BodyBudget {
    /// `None` without a limit.
    room: Option<(Arc<Semaphore>, u32)>,
}

/// The queue has closed, and the request has not run.
pub struct Closed;

/// Gives the room back when it goes.
pub type BodyRoom = Option<OwnedSemaphorePermit>;

impl BodyBudget {
    pub fn new(bytes: u64) -> Self {
        let most = Semaphore::MAX_PERMITS.min(u32::MAX as usize) as u64;
        let units = (bytes / UNIT).min(most) as u32;
        let room = (units > 0).then(|| (Arc::new(Semaphore::new(units as usize)), units));
        Self { room }
    }

    pub fn from_environment() -> anyhow::Result<Self> {
        let megabytes = crate::env_vars::optional::<u64>("CELLD_REQUEST_BODY_BUDGET_MB")?;
        let bytes = megabytes.map(|megabytes| megabytes.saturating_mul(1 << 20));
        Ok(Self::new(
            bytes.unwrap_or_else(crate::machine::request_body_bytes),
        ))
    }

    /// Wait for room for a body of `bytes`. One that is larger than the whole
    /// budget takes all of it. Whoever stops waiting leaves the queue.
    pub async fn room(&self, bytes: u64) -> Result<BodyRoom, Closed> {
        let Some((room, all)) = self.room.as_ref().filter(|_| bytes > SMALL_BYTES) else {
            return Ok(None);
        };
        let units = u32::try_from(bytes.div_ceil(UNIT)).unwrap_or(u32::MAX);
        let room = room.clone().acquire_many_owned(units.min(*all)).await;
        room.map(Some).map_err(|_| Closed)
    }

    /// Send away all that wait, and all that come. Those that have room keep it.
    pub fn close(&self) {
        if let Some((room, _)) = &self.room {
            room.close();
        }
    }
}
