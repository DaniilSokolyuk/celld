//! A delivery that a full node refuses is no attempt of the consumer.

// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::{Duration, Instant};

use support::Dev;

const CONFIG: &str = r#"{
  "name":"full", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[{"queue":"jobs","max_batch_timeout":0,"max_retries":0}]
  }
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/send") await env.JOBS.send("job", { delaySeconds: 2 });
    else await new Promise((resolve) => setTimeout(resolve, 6000));
    return new Response("done");
  },
  queue(batch) {
    console.log(`got ${batch.messages[0].body} attempt ${batch.messages[0].attempts}.`);
  },
};
"#;

/// The node is full when the message is due. Its lease once spent the only
/// attempt, and the message was dropped, although no consumer had seen it.
#[tokio::test]
async fn a_message_that_finds_no_place_keeps_its_attempts() {
    let env = [
        ("CELLD_MAX_REQUESTS", "2"),
        ("CELLD_ADMISSION_WAIT_MS", "200"),
        // A lease takes both of them.
        ("CELLD_HANDLER_BUDGET_S", "8"),
        ("CELLD_OPERATION_DEADLINE_MS", "3000"),
    ];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    assert_eq!(dev.get("/send").await.0, 200);
    let (first, second) = tokio::join!(dev.get("/hold"), dev.get("/hold"));
    assert_eq!((first.0, second.0), (200, 200));
    assert!(
        dev.log().contains("stateless request limit"),
        "{}",
        dev.log()
    );

    let started = Instant::now();
    while !dev.log().contains("got job attempt 1.") {
        assert!(started.elapsed() < Duration::from_secs(20), "{}", dev.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
