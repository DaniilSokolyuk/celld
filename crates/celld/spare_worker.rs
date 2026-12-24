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

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Wake, Waker};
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
        runtime.spawn(async move {
            // Tasks that only this worker can wake or run must not sleep with it. One
            // lies in its LIFO slot when it took this task from outside, and those
            // that have yielded wait in a list of its thread. Tokio moves them all to
            // the queue, from which another worker can take them, before it blocks in
            // place.
            loop {
                tokio::task::block_in_place(|| ());
                if holds_a_worker() {
                    break held.hold();
                }
                tokio::task::yield_now().await;
            }
        });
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

/// Whether the thread of this task still is a worker. After it has blocked in place
/// another thread can have become the worker instead, and to hold this one would
/// be of no use. A worker keeps the waker of a task that yields for later, and any
/// other thread wakes it at once.
fn holds_a_worker() -> bool {
    struct Woken(AtomicBool);
    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let woken = Arc::new(Woken(AtomicBool::new(false)));
    let waker = Waker::from(woken.clone());
    let yielded = std::pin::pin!(tokio::task::yield_now());
    let _ = yielded.poll(&mut Context::from_waker(&waker));
    !woken.0.load(Ordering::Relaxed)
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
    use std::sync::atomic::AtomicU64;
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

    /// Connections that are always busy, and a worker that falls asleep among them
    /// again and again. None of them may sleep with it.
    #[test]
    fn no_task_sleeps_with_the_worker() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const CONNECTIONS: usize = 16;

        let sleeps = || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let rounds: Arc<[AtomicU64; CONNECTIONS]> = Arc::default();
            runtime.block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                for connection in 0..CONNECTIONS {
                    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
                    let (mut server, _) = listener.accept().await.unwrap();
                    tokio::spawn(async move {
                        let mut byte = [0];
                        while server.read_exact(&mut byte).await.is_ok() {
                            tokio::task::yield_now().await;
                            server.write_all(&byte).await.unwrap();
                        }
                    });
                    let rounds = rounds.clone();
                    tokio::spawn(async move {
                        let mut byte = [1];
                        loop {
                            client.write_all(&byte).await.unwrap();
                            client.read_exact(&mut byte).await.unwrap();
                            rounds[connection].fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
            for _ in 0..200 {
                let sleep = Sleep::begin(runtime.handle());
                std::thread::sleep(Duration::from_millis(5));
                let before = rounds.each_ref().map(|count| count.load(Ordering::Relaxed));
                let started = Instant::now();
                for (count, before) in rounds.iter().zip(before) {
                    while count.load(Ordering::Relaxed) == before {
                        if started.elapsed() > Duration::from_secs(5) {
                            // The runtime could not end otherwise.
                            sleep.end();
                            panic!("a connection sleeps with the worker");
                        }
                        // The look of the thread, which also wakes a worker.
                        runtime.spawn(async {});
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                sleep.end();
                std::thread::sleep(Duration::from_millis(2));
            }
            runtime.shutdown_background();
        };
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(sleeps);
            }
        });
    }
}
