// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Which instance of an object an event runs for, and the end of an instance.
//!
//! An instance lives from the first event of its scope until the object leaves the
//! isolate, or `ctx.abort()` or a failed critical section resets it. Its events then end
//! with it: their timers, calls and `waitUntil` work are dropped, and one without an
//! answer fails. A promise of another object can still resume its code. The id of an
//! event context carries a serial of its instance, so the host knows such code, refuses
//! its storage and its sockets, and drops the operations that it starts.
//!
//! The serial in the id is from meln1k/cellDST@53a4e380. That fork also stops the code
//! itself, which needs a patched V8.

use super::{actor_runtime_state, ActorRuntimeState, IoContext};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Marks the id of an event of an object. Other contexts take ids from a plain counter.
const OF_AN_OBJECT: u64 = 1 << 63;
/// The number of the event is below the serial of its instance. An instance takes another
/// serial when its events fill one.
const EVENT_BITS: u32 = 24;
/// Process-wide, like the ids: the input gates of all isolates name their owners by them.
static NEXT_SERIAL: AtomicU64 = AtomicU64::new(1);

/// Workerd's message for the I/O of a context that has ended.
pub(super) const ENDED: &str =
    "The execution context which hosts this callback is no longer running.";

fn serial_of(id: u64) -> Option<u64> {
    (id & OF_AN_OBJECT != 0).then_some((id & !OF_AN_OBJECT) >> EVENT_BITS)
}

/// Whether the event ran for an object and not for a Worker.
pub(super) fn is_of_an_object(id: u64) -> bool {
    serial_of(id).is_some()
}

/// The running instances of one isolate.
#[derive(Default)]
pub(super) struct Instances {
    of_scope: HashMap<String, Instance>,
    running: HashSet<u64>,
    /// The events that ended their instance themselves and still have to answer.
    answering: HashSet<u64>,
}

#[derive(Default)]
struct Instance {
    serials: Vec<u64>,
    events: u64,
}

impl Instances {
    /// The id of the next event of `scope`, whose instance begins with its first one.
    pub(super) fn next_event_id(&mut self, scope: &str) -> u64 {
        let instance = self.of_scope.entry(scope.to_string()).or_default();
        if instance.serials.is_empty() || instance.events + 1 >= 1 << EVENT_BITS {
            let serial = NEXT_SERIAL.fetch_add(1, Ordering::Relaxed);
            instance.serials.push(serial);
            instance.events = 0;
            self.running.insert(serial);
        }
        instance.events += 1;
        let serial = instance.serials.last().expect("an instance has a serial");
        OF_AN_OBJECT | serial << EVENT_BITS | instance.events
    }

    /// What names the running instance of `scope`, or 0.
    pub(super) fn serial(&self, scope: &str) -> u64 {
        let instance = self.of_scope.get(scope);
        instance
            .and_then(|instance| instance.serials.first().copied())
            .unwrap_or(0)
    }

    /// The object whose running instance has the event `id`.
    pub(super) fn scope_of(&self, id: u64) -> Option<String> {
        let serial = serial_of(id)?;
        let mut all = self.of_scope.iter();
        all.find(|(_, instance)| instance.serials.contains(&serial))
            .map(|(scope, _)| scope.clone())
    }

    /// Whether code of the event context `id` runs for an instance that has not ended.
    fn runs(&self, id: u64) -> bool {
        serial_of(id).is_none_or(|serial| self.running.contains(&serial))
    }

    /// Whether code of the event context `id` can still act. Code without an object can.
    pub(super) fn acts(&self, id: u64) -> bool {
        self.runs(id) || self.answering.contains(&id)
    }

    pub(super) fn answered(&mut self, id: u64) {
        self.answering.remove(&id);
    }
}

/// End the running instance of `cell`. With a serial, only the one that it names: what is
/// left of an instance cannot end the next one. The event that `answering` names has ended
/// it and still answers.
pub(super) fn end(
    scope: &mut v8::PinScope,
    cell: &str,
    serial: Option<u64>,
    answering: Option<u64>,
    reason: &str,
) {
    let state = actor_runtime_state(scope);
    let ended: Vec<u64> = {
        let mut instances = state.instances.lock().unwrap();
        let named = serial.is_none_or(|serial| instances.serial(cell) == serial);
        let Some(instance) = named.then(|| instances.of_scope.remove(cell)).flatten() else {
            return;
        };
        for serial in &instance.serials {
            instances.running.remove(serial);
        }
        *state.acting.lock().unwrap() = None;
        instance.serials
    };
    crate::ws_registry::ws_drop_regular(cell);
    let of_the_ended = |id: u64| serial_of(id).is_some_and(|serial| ended.contains(&serial));
    // An upgrade under the lock may drop the last reference, and that takes the lock.
    let contexts: Vec<_> = {
        let contexts = state.io_contexts.lock().unwrap();
        let contexts = contexts.iter().filter(|(id, _)| of_the_ended(**id));
        contexts.map(|(id, weak)| (*id, weak.clone())).collect()
    };
    for (id, context) in contexts {
        let Some(context): Option<Arc<IoContext>> = context.upgrade() else {
            continue;
        };
        if Some(id) == answering {
            state.instances.lock().unwrap().answering.insert(id);
            context.end_instance(reason, true);
        } else {
            context.end_instance(reason, false);
            super::finish_retired_input_gate_context(scope, &context);
        }
    }
}

/// End every event of an isolate whose heap is full, those of a Worker too.
pub(super) fn end_all(scope: &mut v8::PinScope) {
    let state = actor_runtime_state(scope);
    let cells: Vec<String> = {
        let instances = state.instances.lock().unwrap();
        instances.of_scope.keys().cloned().collect()
    };
    for cell in cells {
        crate::ws_registry::ws_drop_regular(&cell);
    }
    let contexts: Vec<_> = {
        let contexts = state.io_contexts.lock().unwrap();
        contexts.values().cloned().collect()
    };
    for context in contexts.iter().filter_map(std::sync::Weak::upgrade) {
        context.end_instance(crate::engine_api::WORKER_HEAP_FULL, false);
        super::finish_retired_input_gate_context(scope, &context);
    }
}

/// Whether an op acts on what the next instance has as well: the storage, the alarm and
/// the sockets. An op that only starts an operation is refused when a driver takes it.
///
/// Three ops of the hot path need no check. A cursor has an id, which ends with the
/// database, and a flush writes only what an instance that runs has queued.
pub(super) const fn acts_on_the_object(op: &str) -> bool {
    const UNCHECKED: [&str; 3] = [
        "__sql_cursor_next",
        "__sql_cursor_close",
        "__storage_flush_pending_puts",
    ];
    let mut unchecked = 0;
    while unchecked < UNCHECKED.len() {
        if op.len() == UNCHECKED[unchecked].len() && starts_with(op, UNCHECKED[unchecked]) {
            return false;
        }
        unchecked += 1;
    }
    const PREFIXES: [&str; 6] = [
        "__storage_",
        "__sql_",
        "__d1_",
        "__alarm_",
        "__queue_alarm_",
        "__ws_",
    ];
    let mut prefix = 0;
    while prefix < PREFIXES.len() {
        if starts_with(op, PREFIXES[prefix]) {
            return true;
        }
        prefix += 1;
    }
    false
}

const fn starts_with(op: &str, prefix: &str) -> bool {
    let (op, prefix) = (op.as_bytes(), prefix.as_bytes());
    let mut at = 0;
    while at < prefix.len() && at < op.len() && op[at] == prefix[at] {
        at += 1;
    }
    at == prefix.len()
}

/// Refuse the op of an instance that has ended. What only cleans up does nothing instead:
/// the end has rolled back and closed all that it could mean.
///
/// The event that ended its instance itself still answers, and its code goes on after a
/// `ctx.abort()`. It writes nothing more, and a transaction that it has open cannot commit,
/// but it can roll that back.
pub(super) fn refuses(
    scope: &mut v8::PinScope,
    op: &str,
    args: &v8::FunctionCallbackArguments,
) -> bool {
    let record = scope.get_continuation_preserved_embedder_data();
    let state = scope
        .get_slot::<Arc<ActorRuntimeState>>()
        .expect("actor runtime state slot");
    if (state.acting.lock().unwrap().as_ref()).is_some_and(|acting| *acting == record) {
        return false;
    }
    let Some(id) = super::reaction_continuation_id(scope) else {
        return false;
    };
    if serial_of(id).is_none() {
        return false;
    }
    let state = actor_runtime_state(scope);
    let (runs, answers) = {
        let instances = state.instances.lock().unwrap();
        (instances.runs(id), instances.acts(id))
    };
    if runs {
        // Only here: an event that only answers has not the right to each op.
        *state.acting.lock().unwrap() = Some(v8::Global::new(scope, record));
        return false;
    }
    let rolls_back = op == "__storage_transaction_control"
        && args
            .get(1)
            .to_rust_string_lossy(scope)
            .starts_with("rollback");
    if rolls_back && answers {
        return false;
    }
    let cleans_up =
        rolls_back || matches!(op, "__storage_cancel_pending_puts" | "__ws_take_released");
    if !cleans_up {
        let message = v8::String::new(scope, ENDED).unwrap();
        let error = v8::Exception::error(scope, message);
        scope.throw_exception(error);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_acts_as_long_as_its_instance_runs() {
        let mut instances = Instances::default();
        let (first, second) = (instances.next_event_id("a"), instances.next_event_id("a"));
        let other = instances.next_event_id("b");
        assert_eq!(serial_of(first), serial_of(second));
        assert_ne!(first, second);
        assert_ne!(serial_of(first), serial_of(other));
        for serial in instances.of_scope.remove("a").unwrap().serials {
            instances.running.remove(&serial);
        }
        let next = instances.next_event_id("a");
        assert!(!instances.acts(first) && !instances.acts(second));
        assert!(instances.acts(other) && instances.acts(next));
        assert!(instances.acts(1), "a request of a Worker has no instance");
    }

    #[test]
    fn an_instance_takes_another_serial_when_its_events_fill_one() {
        let mut instances = Instances::default();
        let first = instances.next_event_id("a");
        instances.of_scope.get_mut("a").unwrap().events = (1 << EVENT_BITS) - 1;
        let next = instances.next_event_id("a");
        assert_ne!(serial_of(first), serial_of(next));
        assert!(instances.acts(first) && instances.acts(next));
        assert_eq!(Some(instances.serial("a")), serial_of(first));
    }

    #[test]
    fn the_ops_that_act_on_the_object() {
        for op in [
            "__sql_cursor_start",
            "__storage_put",
            "__alarm_set",
            "__ws_send",
        ] {
            assert!(acts_on_the_object(op), "{op}");
        }
        for op in [
            "__op_timer",
            "__do_call",
            "__storage",
            "__w",
            "__sql_cursor_next",
        ] {
            assert!(!acts_on_the_object(op), "{op}");
        }
    }
}
