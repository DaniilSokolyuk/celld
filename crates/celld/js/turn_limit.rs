// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The end of a turn that does not end by itself.
//!
//! The handler budget answers a caller between two turns, and a loop is within one: it
//! had its isolate until the node stopped. So no turn is longer than the budget, one after
//! the answer or without a request neither, and a node that stops ends what still runs
//! when its handlers have had their time.
//!
//! The thread of [`crate::spare_worker`] looks now and then. It ends a turn as the CPU
//! limit does ([`super::CpuWatchdog`]), whose guards say when JavaScript runs.

use super::{ActorRuntimeState, ExecutionTermination};
use crate::statement_limit;
use std::cell::Cell;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

thread_local! {
    static BEGAN: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// The turn of this thread runs until this is dropped. It can load a Worker, whose top
/// level has time of its own, and goes on after that.
pub(crate) struct Turn(Option<Instant>);

pub(crate) fn begin() -> Turn {
    Turn(BEGAN.replace(Some(Instant::now())))
}

impl Drop for Turn {
    fn drop(&mut self) {
        BEGAN.set(self.0);
    }
}

/// What a turn that was ended leaves to do has time of its own.
pub(super) fn begin_again() {
    BEGAN.set(BEGAN.get().map(|_| Instant::now()));
}

/// When the turn of this thread is over.
pub(crate) fn deadline() -> Option<Instant> {
    BEGAN.get().map(|began| began + super::handler_budget())
}

/// The turn that runs JavaScript in an isolate began then.
#[derive(Default)]
pub(super) struct Running(Option<Instant>);

impl Running {
    pub(super) fn now() -> Self {
        Self(Some(BEGAN.get().unwrap_or_else(Instant::now)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum End {
    Budget,
    Stop,
}

/// What an application reads of a call that the stop of the node cut.
pub(super) const STOPPED: &str = "the node stops the object; the call ran and did not \
                                  finish, and what it wrote can be kept";

impl End {
    /// The budget has the words that a caller gets who waits for a promise.
    pub(super) fn error(self) -> anyhow::Error {
        match self {
            Self::Budget => {
                super::TurnTooLong(super::over_budget(super::handler_budget()).to_string()).into()
            }
            Self::Stop => super::CutByStop(STOPPED.into()).into(),
        }
    }

    /// Why the other events of the object end.
    pub(super) fn reset(self) -> String {
        match self {
            Self::Budget => format!(
                "the Durable Object was reset, because it ran for more than {}s without a pause",
                super::handler_budget().as_secs()
            ),
            Self::Stop => STOPPED.to_string(),
        }
    }
}

/// Whether a turn is over, and why. At a stop it has the time of a last statement more. A
/// statement ends without it, and the application can catch that and answer.
fn over(
    began: Instant,
    now: Instant,
    budget: Duration,
    stop: Option<Instant>,
    last: Duration,
) -> Option<End> {
    if stop.is_some_and(|stop| now >= stop.max(began) + last) {
        return Some(End::Stop);
    }
    (now >= began + budget).then_some(End::Budget)
}

/// What the looking thread knows of an isolate. It must not keep the rest of the state: that
/// has handles of V8, which only the thread of the isolate can drop.
struct Watched {
    isolate: v8::IsolateHandle,
    running: Weak<Mutex<Running>>,
    termination: Arc<Mutex<Option<ExecutionTermination>>>,
    script: String,
}

static ISOLATES: Mutex<Vec<Watched>> = Mutex::new(Vec::new());

/// Look at the turns of this isolate from now on.
pub(super) fn watch(isolate: v8::IsolateHandle, state: &ActorRuntimeState) {
    let mut isolates = ISOLATES.lock().expect("watched isolates poisoned");
    isolates.push(Watched {
        isolate,
        running: Arc::downgrade(&state.running_turn),
        termination: state.termination.clone(),
        script: state.script_name.clone(),
    });
}

pub(super) fn is_over_budget(error: &anyhow::Error) -> bool {
    error.to_string() == End::Budget.error().to_string()
}

/// End the turns that are over.
pub(crate) fn look() {
    let mut isolates = ISOLATES.lock().expect("watched isolates poisoned");
    isolates.retain(|isolate| isolate.running.strong_count() > 0);
    let now = Instant::now();
    for watched in isolates.iter() {
        let Some(running) = watched.running.upgrade() else {
            continue;
        };
        // The turn takes the lock when its JavaScript has ended, and then looks whether it
        // was ended.
        let mut running = running.lock().expect("running turn poisoned");
        let end = running.0.and_then(|began| {
            let last = statement_limit::last_statement();
            over(
                began,
                now,
                super::handler_budget(),
                statement_limit::stop(),
                last,
            )
        });
        let Some(end) = end else {
            continue;
        };
        running.0 = None;
        let mut termination = (watched.termination.lock()).expect("termination lock poisoned");
        if termination.is_none() {
            tracing::warn!(script = %watched.script, ?end, "ended a turn that did not end by itself");
            *termination = Some(ExecutionTermination {
                error: end.reset(),
                actor_scope: None,
                context_id: None,
                end: Some(end),
            });
            watched.isolate.terminate_execution();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_goes_on_after_the_load_of_a_worker() {
        let turn = begin();
        let began = BEGAN.get();
        drop(begin());
        assert_eq!(BEGAN.get(), began);
        drop(turn);
        assert_eq!(BEGAN.get(), None);
    }

    #[test]
    fn a_turn_has_its_budget_and_at_a_stop_a_last_moment() {
        let began = Instant::now();
        let ms = Duration::from_millis;
        for (now, stop, end) in [
            (2999, None, None),
            (3000, None, Some(End::Budget)),
            (2499, Some(1500), None),
            (2500, Some(1500), Some(End::Stop)),
            // A stop makes nothing longer.
            (3000, Some(2500), Some(End::Budget)),
        ] {
            let stop = stop.map(|stop| began + ms(stop));
            let over = over(began, began + ms(now), ms(3000), stop, ms(1000));
            assert_eq!(over, end, "{now} {stop:?}");
        }
        // It began after the stop.
        let (stop, last) = (Some(began), ms(1000));
        let began = began + ms(500);
        assert_eq!(over(began, began + ms(999), ms(3000), stop, last), None);
        assert_eq!(
            over(began, began + ms(1000), ms(3000), stop, last),
            Some(End::Stop)
        );
    }
}
