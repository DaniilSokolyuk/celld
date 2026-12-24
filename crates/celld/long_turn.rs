// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A long turn gives its Tokio worker back.
//!
//! A worker keeps tasks that no other one can take: the one that was woken last,
//! and those that have yielded. When a turn begins before them, they wait for its
//! end, and one of them can be a connection of a client or the task that accepts
//! new ones. Another worker does not help, because it cannot see them.
//!
//! Only the thread of the turn can give them away, so a long turn does that itself
//! at the places that it passes: the progress handler of SQLite, a read of a page
//! from the bucket, and an interrupt of V8 for JavaScript. Another thread takes the
//! worker over there with all its tasks, and the turn goes on without one. A turn
//! that is short does nothing of this, because a change of threads would cost more
//! than the turn.
//!
//! A turn that begins with a single long call, for example the parsing of a large
//! JSON text, passes none of these places before the call returns.

// It serves the runtime below the execution boundary.
#![allow(clippy::disallowed_methods)]

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A turn is long from here on.
const LONG: Duration = Duration::from_millis(50);

/// How long the turn waits for the other thread to take the worker. A turn that
/// goes on earlier than that has its worker back.
const HANDOVER: Duration = Duration::from_millis(1);

/// A turn that holds a worker.
struct Turn {
    id: u64,
    started: Instant,
    isolate: Option<v8::IsolateHandle>,
    /// V8 has an interrupt that has not run yet. It waits as long as the turn is in
    /// a statement or another call of the host.
    asked: bool,
}

static TURNS: Mutex<Vec<Turn>> = Mutex::new(Vec::new());

thread_local! {
    /// The turn that holds the worker of this thread, and when it tries next to
    /// give it back.
    static HELD: Cell<Option<(u64, Instant)>> = const { Cell::new(None) };
}

/// The turn holds the worker of this thread until this is dropped or the worker is
/// given back.
pub(crate) struct HeldWorker(());

pub(crate) fn begin(isolate: Option<v8::IsolateHandle>) -> HeldWorker {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let started = Instant::now();
    TURNS.lock().expect("turns poisoned").push(Turn {
        id,
        started,
        isolate,
        asked: false,
    });
    HELD.set(Some((id, started + LONG)));
    HeldWorker(())
}

impl Drop for HeldWorker {
    fn drop(&mut self) {
        if let Some((id, _)) = HELD.take() {
            forget(id);
        }
    }
}

fn forget(id: u64) {
    let mut turns = TURNS.lock().expect("turns poisoned");
    turns.retain(|turn| turn.id != id);
}

/// A turn that has run for long gives its worker back.
pub(crate) fn passes() {
    if let Some((_, next)) = HELD.get() {
        if Instant::now() >= next {
            give_back(|| std::thread::sleep(HANDOVER));
        }
    }
}

/// Run an operation that takes longer than a change of threads. A turn gives its
/// worker back before it.
pub(crate) fn wait<T>(operation: impl FnOnce() -> T) -> T {
    match HELD.get() {
        Some(_) => give_back(operation),
        None => operation(),
    }
}

fn give_back<T>(operation: impl FnOnce() -> T) -> T {
    let result = crate::asyncrt::in_place(operation);
    if let Some((id, _)) = HELD.get() {
        if crate::asyncrt::holds_a_worker() {
            HELD.set(Some((id, Instant::now() + LONG)));
        } else {
            HELD.set(None);
            forget(id);
        }
    }
    result
}

/// Interrupt the JavaScript of the long turns. The thread of
/// [`crate::spare_worker`] calls this now and then.
pub(crate) fn ask() {
    let mut turns = TURNS.lock().expect("turns poisoned");
    for turn in turns.iter_mut() {
        let isolate = turn.isolate.as_ref().filter(|_| !turn.asked);
        if let Some(isolate) = isolate.filter(|_| turn.started.elapsed() >= LONG) {
            isolate.request_interrupt(interrupted, std::ptr::null_mut());
            turn.asked = true;
        }
    }
}

/// V8 calls this on the thread of the turn. The interrupt can be one of an earlier
/// turn of the isolate, which has ended before V8 looked.
unsafe extern "C" fn interrupted(_: v8::UnsafeRawIsolatePtr, _: *mut std::ffi::c_void) {
    if let Some((id, _)) = HELD.get() {
        let mut turns = TURNS.lock().expect("turns poisoned");
        for turn in turns.iter_mut().filter(|turn| turn.id == id) {
            turn.asked = false;
        }
        drop(turns);
        passes();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A turn wakes a task, which Tokio keeps for the worker of the turn. The turn
    /// is long, and the task runs before it ends.
    #[test]
    fn a_long_turn_does_not_keep_the_tasks_of_its_worker() {
        let runtime = crate::asyncrt::unit_test_runtime();
        let turn = |go_on: fn()| {
            let turn = async move {
                let (send, receive) = std::sync::mpsc::channel();
                tokio::spawn(async move { send.send(()) });
                let _held = begin(None);
                go_on();
                receive.try_recv().is_ok()
            };
            runtime.block_on(async { tokio::spawn(turn).await.unwrap() })
        };
        assert!(turn(|| {
            let started = Instant::now();
            while started.elapsed() < 4 * LONG {
                passes();
                std::thread::sleep(HANDOVER);
            }
        }));
        assert!(turn(|| wait(|| std::thread::sleep(LONG))));
        // It would run only after the turn otherwise.
        assert!(!turn(|| std::thread::sleep(LONG)));
    }
}
