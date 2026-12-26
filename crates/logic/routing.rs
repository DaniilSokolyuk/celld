// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Whether a failed peer dispatch may be re-sent.
//!
//! A cell runs on exactly one node, so every other node forwards to the
//! owner. When that forward fails, celld must decide between two bad
//! options: fail the caller, or re-send and risk running the request twice.
//! The deciding fact is how far the attempt got. A connection that was never
//! established carried no request bytes, so the owner's cell is untouched and
//! a fresh attempt cannot double-apply. Every other failure — a timeout after
//! the request was written, a truncated body, a decode error — leaves the
//! outcome ambiguous: the owner may have run it and lost the reply. Re-sending
//! those would break at-most-once execution.
//!
//! The case this exists for is a burst of cold activations, where TCP
//! handshakes stall past the client's connect timeout. Those forwards never
//! reached the owner, so surfacing them to the caller is a self-inflicted
//! error.

/// How far a dispatch attempt got before it failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt {
    /// The peer answered that it no longer owns the cell. Nothing ran.
    NotOwner,
    /// The connection was never established. No bytes reached the owner.
    NeverConnected,
    /// The peer takes no call yet, because it still starts. Nothing ran. Another
    /// attempt at once would find it no further, so the caller waits first.
    Starts,
    /// The request was on the wire when the attempt failed. The owner may or
    /// may not have run it.
    Ambiguous,
}

/// Per-request state of the redispatches that go out at once. Each recoverable
/// failure class gets one, counted separately. After it the caller waits for
/// another owner until its deadline.
#[derive(Debug, Default)]
pub struct Dispatcher {
    retried_not_owner: bool,
    retried_never_connected: bool,
}

impl Dispatcher {
    /// Record a failed attempt. Return `true` when the caller can safely
    /// invalidate the failed route and dispatch the request again.
    pub fn redispatch(&mut self, attempt: Attempt) -> bool {
        match attempt {
            Attempt::Ambiguous | Attempt::Starts => false,
            Attempt::NotOwner if self.retried_not_owner => false,
            Attempt::NotOwner => {
                self.retried_not_owner = true;
                true
            }
            Attempt::NeverConnected if self.retried_never_connected => false,
            Attempt::NeverConnected => {
                self.retried_never_connected = true;
                true
            }
        }
    }
}

/// The requests that wait for the successor of an owner that takes no connection.
///
/// Each of them stays in memory with its body, for as long as the lease of a node
/// that died without a word. A small node has no room for all that arrive meanwhile,
/// so the ones above these bounds fail at once. Nothing has run of them.
#[derive(Debug, Default)]
pub struct WaitingRoom {
    requests: usize,
    bytes: usize,
}

impl WaitingRoom {
    pub const MAX_REQUESTS: usize = 512;
    pub const MAX_BYTES: usize = 16 << 20;

    pub const fn new() -> Self {
        Self {
            requests: 0,
            bytes: 0,
        }
    }

    /// False when a request with a body of `bytes` cannot wait.
    pub fn enter(&mut self, bytes: usize) -> bool {
        let full = self.bytes.saturating_add(bytes);
        if self.requests == Self::MAX_REQUESTS || full > Self::MAX_BYTES {
            return false;
        }
        self.requests += 1;
        self.bytes = full;
        true
    }

    pub fn leave(&mut self, bytes: usize) {
        self.requests -= 1;
        self.bytes -= bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_waiting_room_has_a_bound_of_requests_and_of_bytes() {
        let mut room = WaitingRoom::new();
        for _ in 0..WaitingRoom::MAX_REQUESTS {
            assert!(room.enter(0));
        }
        assert!(!room.enter(0));
        room.leave(0);
        assert!(!room.enter(WaitingRoom::MAX_BYTES + 1));
        assert!(room.enter(WaitingRoom::MAX_BYTES));
        room.leave(0);
        assert!(!room.enter(1));
        room.leave(WaitingRoom::MAX_BYTES);
        assert!(room.enter(1));
    }
}
