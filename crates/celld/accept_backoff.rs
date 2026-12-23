// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The accept errors of a listener that serves.
//!
//! An accept fails for reasons that pass: the client is gone before its
//! connection is taken, or the process or the machine has no free descriptor. The
//! listener pauses then and goes on. Meanwhile the connections that end give
//! their descriptors back.
//!
//! Clients can hold every descriptor for longer than the lease of the node lives,
//! and a node that cannot open a connection to its store loses the lease and ends.
//! So the listener for clients keeps some descriptors back. It gives them to the
//! rest of the node when no other is free, and takes no client until it has them
//! again.

use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::time::Duration;

use crate::asyncrt;

/// The first pause: short enough to keep peer and health traffic available.
const INITIAL: Duration = Duration::from_millis(10);
/// The longest pause, which bounds the work on a listener that keeps failing.
const MAX: Duration = Duration::from_secs(1);
/// A listener without descriptors takes one connection for each that ends, so
/// failures and successes alternate. One line in this time tells of all.
const REPORT_EVERY_MS: u64 = 10_000;

/// One more descriptor of this process, or the error that says that none is free.
fn another_descriptor() -> io::Result<OwnedFd> {
    io::stdin().as_fd().try_clone_to_owned()
}

/// Each failure pauses the listener twice as long as the last one, up to
/// [`MAX`]. A connection that it takes starts this over.
pub struct AcceptBackoff {
    /// The name of the listener in the log, such as `public`.
    surface: &'static str,
    delay: Duration,
    /// When the paused listener accepts again.
    paused_until_ms: Option<u64>,
    /// All failures of this listener.
    failures: u64,
    reported_ms: Option<u64>,
    reserve: Reserve,
}

/// The most descriptors that a reserve takes, and the share of the limit that a
/// low limit gives it.
const RESERVE: u64 = 512;
const RESERVE_SHARE: u64 = 8;

/// Descriptors that nothing uses, so that some are free when all are taken.
#[derive(Default)]
struct Reserve {
    size: usize,
    held: Vec<OwnedFd>,
}

impl Reserve {
    /// Take all of it, or nothing.
    fn fill(&mut self) -> io::Result<()> {
        while self.held.len() < self.size {
            match another_descriptor() {
                Ok(descriptor) => self.held.push(descriptor),
                Err(error) => {
                    self.held.clear();
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}

impl AcceptBackoff {
    pub fn new(surface: &'static str) -> Self {
        Self {
            surface,
            delay: INITIAL,
            paused_until_ms: None,
            failures: 0,
            reported_ms: None,
            reserve: Reserve::default(),
        }
    }

    /// Keep descriptors back for the node, whose process may open `limit`.
    pub fn with_reserve(mut self, limit: u64) -> Self {
        self.reserve.size = RESERVE.min(limit / RESERVE_SHARE) as usize;
        if let Err(error) = self.reserve.fill() {
            self.failed(&error);
        }
        self
    }

    /// Notice that no descriptor is free although no accept has failed: the last
    /// ones can go to a client that nobody follows, or to a database.
    pub fn check(&mut self) {
        if self.reserve.held.is_empty() {
            return;
        }
        if let Err(error) = another_descriptor() {
            self.failed(&error);
        }
    }

    pub fn accepting(&self) -> bool {
        self.paused_until_ms.is_none()
    }

    /// The connection, or `None` when the accept failed and the listener pauses.
    /// An error says that the listener itself is gone.
    pub fn take<T>(&mut self, accepted: io::Result<T>) -> io::Result<Option<T>> {
        match accepted {
            Ok(connection) => {
                self.delay = INITIAL;
                Ok(Some(connection))
            }
            Err(error) if listener_is_gone(&error) => Err(error),
            Err(error) => {
                self.failed(&error);
                Ok(None)
            }
        }
    }

    fn failed(&mut self, error: &io::Error) {
        let now = asyncrt::mono_ms();
        self.reserve.held.clear();
        self.failures += 1;
        if (self.reported_ms).is_none_or(|at| now.saturating_sub(at) >= REPORT_EVERY_MS) {
            self.reported_ms = Some(now);
            tracing::warn!(
                event = "accept_failed",
                surface = self.surface,
                failures = self.failures,
                %error,
                "could not accept a connection; the listener pauses and goes on"
            );
        }
        self.pause(now);
    }

    fn pause(&mut self, now: u64) {
        self.paused_until_ms = Some(now.saturating_add(self.delay.as_millis() as u64));
        self.delay = self.delay.saturating_mul(2).min(MAX);
    }

    /// The end of the pause. The future borrows nothing, so a select can wait on
    /// it beside the arm that ends the pause.
    pub fn resumed(&self) -> asyncrt::Sleep {
        asyncrt::sleep_until(self.paused_until_ms.unwrap_or_else(asyncrt::mono_ms))
    }

    /// Accept again, unless the reserve cannot be taken back yet.
    pub fn resume(&mut self) {
        match self.reserve.fill() {
            Ok(()) => self.paused_until_ms = None,
            Err(_) => self.pause(asyncrt::mono_ms()),
        }
    }
}

/// These say that the socket is closed, or is none that listens. Every other
/// error is one of a connection or of a moment, also one that nobody expects.
fn listener_is_gone(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EBADF | libc::EINVAL | libc::ENOTSOCK | libc::EOPNOTSUPP)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(errno: i32) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(errno))
    }

    /// The pause reads the clock of the process.
    fn clock() {
        crate::asyncrt::unit_test_runtime();
    }

    #[test]
    fn only_a_listener_that_is_gone_ends_the_accepts() {
        clock();
        for errno in [
            libc::ECONNABORTED,
            libc::EMFILE,
            libc::ENFILE,
            libc::ENOBUFS,
        ] {
            let mut backoff = AcceptBackoff::new("public");
            assert_eq!(backoff.take(failed(errno)).unwrap(), None);
            assert!(!backoff.accepting());
        }
        for errno in [libc::EBADF, libc::EINVAL, libc::ENOTSOCK] {
            let mut backoff = AcceptBackoff::new("public");
            backoff.take(failed(errno)).unwrap_err();
        }
    }

    #[test]
    fn the_pause_grows_to_a_second_and_a_connection_starts_it_over() {
        clock();
        let mut backoff = AcceptBackoff::new("public");
        let mut pauses = Vec::new();
        for _ in 0..9 {
            pauses.push(backoff.delay.as_millis());
            backoff.take(failed(libc::EMFILE)).unwrap();
            backoff.resume();
        }
        assert_eq!(pauses, [10, 20, 40, 80, 160, 320, 640, 1000, 1000]);
        assert_eq!(backoff.failures, 9);
        assert_eq!(backoff.take(Ok(())).unwrap(), Some(()));
        assert_eq!(backoff.delay, INITIAL);
    }

    #[test]
    fn a_failure_gives_the_reserve_away_and_the_end_of_the_pause_takes_it_back() {
        clock();
        let mut backoff = AcceptBackoff::new("public").with_reserve(80);
        assert_eq!(backoff.reserve.held.len(), 10);
        backoff.take(failed(libc::EMFILE)).unwrap();
        assert_eq!(backoff.reserve.held.len(), 0);
        backoff.resume();
        assert_eq!(backoff.reserve.held.len(), 10);
        assert!(backoff.accepting());
    }
}
