// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A request that answers first drops its timers, and nothing of them may stay.

use super::*;

const WORKER: &str = "export default { fetch() {
  for (let i = 0; i < 300; i++) AbortSignal.timeout(3_600_000);
  return new Response('answered');
} };";

fn worker() -> Worker {
    Worker::load_config(Arc::new(WorkerConfig::new(WorkerConfigOptions {
        src: WORKER.into(),
        script_name: "timers".into(),
        do_classes: Vec::new(),
        bindings: Vec::new(),
        r2_bindings: Vec::new(),
        d1_bindings: Vec::new(),
        kv_bindings: Vec::new(),
        queue_bindings: Vec::new(),
        queue_consumers: Vec::new(),
        workflow_bindings: Vec::new(),
        vars: Vec::new(),
        node: String::new(),
        modules: Vec::new(),
        compat: Compat::default(),
    })))
    .unwrap()
}

/// The timers from `first` on that the process knows. The other tests have some too, but
/// not hundreds.
fn registered(first: u64) -> usize {
    let cancels = timer_cancels().lock().unwrap();
    cancels.keys().filter(|id| **id >= first).count()
}

/// The number of timers that a request has armed when it answers and is over.
fn request(slot: &mut Worker) -> usize {
    let (reply, _answer) = tokio::sync::oneshot::channel();
    let job = crate::WorkerJob::Fetch {
        queued_at: Instant::now(),
        entrypoint: None,
        invocation_limits: None,
        url: "http://localhost/".into(),
        method: "GET".into(),
        body: Vec::new().into(),
        headers: Vec::new(),
        request_id: None,
        tail_report: None,
        reply,
    };
    let first = NEXT_TIMER_ID.load(Ordering::Relaxed);
    let (entry, ops) = slot.turn_begin(job, None);
    assert!(entry.is_some());
    // While the request goes on, each of them can be cancelled.
    assert!(registered(first) >= 300);
    ops.len()
}

#[test]
fn a_request_that_answers_leaves_none_of_its_timers() {
    let runtime = crate::asyncrt::unit_test_runtime();
    crate::runtime::init_engine();
    runtime.block_on(async {
        let mut worker = worker();
        let first = NEXT_TIMER_ID.load(Ordering::Relaxed);
        for _ in 0..3 {
            assert!(request(&mut worker) >= 300);
        }
        let left = registered(first);
        assert!(left < 100, "{left} timers stay in the process");
        // The harness has swept its own at the first timer of each request but the first.
        let inner = worker.inner.as_ref().unwrap();
        let unswept = inner.runtime_state.dropped_timers.lock().unwrap().len();
        assert!(
            (300..600).contains(&unswept),
            "{unswept} timers stay in the isolate"
        );
    });
}
