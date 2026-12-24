// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The Tokio worker that a node has beyond those that run its turns.
//!
//! It is there for the time in which something holds all the others: a long
//! statement, JavaScript in a loop, a page read from the store, a slow disk.
//! While they answer it would only make each request dearer. A task that wakes
//! another one also wakes an idle worker, which takes the task over, and a short
//! request then costs half as much CPU again, most of it in the kernel.
//!
//! So a task that does not return holds this worker asleep. A sleeping worker is
//! busy for Tokio, which then wakes nobody for it. A thread of its own watches
//! whether the runtime still answers, because a runtime that does not cannot find
//! that out itself, and nothing that blocks a worker has to know of this.

// It serves the runtime below the execution boundary.
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use tokio::runtime::Handle;

/// How often the thread looks.
const LOOK: Duration = Duration::from_millis(50);

/// The runtime does not answer when it let this many looks pass. A container whose
/// CPU quota is used up stands still for less than 100 ms at a time, and this must
/// not look the same.
const UNANSWERED_LOOKS: u32 = 3;

/// The worker stays at least this many looks, so that a row of long turns does
/// not send it to sleep between two of them.
const AWAKE_LOOKS: u32 = 20;

/// What one sleep of the worker waits for. Each sleep has its own, so one that is
/// over before a worker has begun it never begins.
#[derive(Default)]
struct Sleep {
    over: Mutex<bool>,
    wake: Condvar,
}

impl Sleep {
    /// Whichever worker takes the task is the spare one from then on.
    fn begin(runtime: &Handle) -> Arc<Self> {
        let sleep = Arc::new(Self::default());
        let held = sleep.clone();
        runtime.spawn(async move { held.hold() });
        sleep
    }

    fn hold(&self) {
        let over = self.over.lock().expect("spare worker poisoned");
        drop(
            self.wake
                .wait_while(over, |over| !*over)
                .expect("spare worker poisoned"),
        );
    }

    fn end(&self) {
        *self.over.lock().expect("spare worker poisoned") = true;
        self.wake.notify_all();
    }
}

/// Lets the spare worker of a runtime sleep until it is needed. The drop wakes it
/// for good, so that the runtime can end.
pub struct SpareWorker {
    stop: Arc<Sleep>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl SpareWorker {
    pub fn start(runtime: &Handle) -> std::io::Result<Self> {
        let stop = Arc::new(Sleep::default());
        let (runtime, stopped) = (runtime.clone(), stop.clone());
        let thread = std::thread::Builder::new()
            .name("spare-worker".to_string())
            .spawn(move || watch(&runtime, &stopped))?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for SpareWorker {
    fn drop(&mut self) {
        self.stop.end();
        if let Some(thread) = self.thread.take() {
            thread.join().expect("spare worker thread panicked");
        }
    }
}

fn watch(runtime: &Handle, stop: &Sleep) {
    let _entered = runtime.enter();
    let answered = Arc::new(AtomicBool::new(true));
    let mut unanswered_looks = 0;
    let mut awake_looks = 0;
    let mut sleep = Some(Sleep::begin(runtime));
    let mut over = stop.over.lock().expect("spare worker poisoned");
    loop {
        over = stop
            .wake
            .wait_timeout(over, LOOK)
            .expect("spare worker poisoned")
            .0;
        if *over {
            break;
        }
        if let Some(asleep) = &sleep {
            if answered.swap(false, Ordering::Relaxed) {
                unanswered_looks = 0;
                let answered = answered.clone();
                runtime.spawn(async move { answered.store(true, Ordering::Relaxed) });
                continue;
            }
            unanswered_looks += 1;
            if unanswered_looks >= UNANSWERED_LOOKS {
                asleep.end();
                tracing::debug!(event = "spare_worker_awake", "the runtime did not answer");
                sleep = None;
                awake_looks = 0;
            }
        } else {
            awake_looks += 1;
            // Nobody can ask the runtime whether it would answer without this
            // worker, but a long turn is known.
            if awake_looks >= AWAKE_LOOKS && !crate::pool::long_turns_hold_the_workers() {
                unanswered_looks = 0;
                sleep = Some(Sleep::begin(runtime));
            }
        }
    }
    if let Some(asleep) = sleep {
        asleep.end();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    async fn thread() -> std::thread::ThreadId {
        tokio::spawn(async {
            tokio::task::yield_now().await;
            std::thread::current().id()
        })
        .await
        .unwrap()
    }

    #[test]
    fn the_worker_is_there_only_while_the_others_are_held() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let spare = SpareWorker::start(runtime.handle()).unwrap();
        runtime.block_on(async {
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                let only = thread().await;
                for _ in 0..200 {
                    assert_eq!(thread().await, only);
                }
                let held = tokio::spawn(async { std::thread::sleep(Duration::from_secs(1)) });
                tokio::time::sleep(Duration::from_millis(5)).await;
                let started = Instant::now();
                assert_ne!(thread().await, only);
                assert!(started.elapsed() < Duration::from_millis(500));
                assert!(!held.is_finished());
                held.await.unwrap();
            }
        });
        drop(spare);
        // It would hang here if the worker still slept.
        drop(runtime);
    }
}
