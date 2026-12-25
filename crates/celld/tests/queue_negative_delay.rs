//! A negative delay is none, as in Miniflare, whose timer takes it for zero.

// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::Duration;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"delays", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[{"queue":"jobs","max_batch_timeout":0,"retry_delay":60}]
  }
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    await env.JOBS.sendBatch(["done", "again"].map((body) => ({ body })));
    await env.JOBS.send("all", { delaySeconds: 2 });
    return new Response("sent");
  },
  queue(batch) {
    for (const message of batch.messages) {
      console.log(`got ${message.body} attempt ${message.attempts}.`);
      if (message.body === "again" && message.attempts === 1) message.retry({ delaySeconds: -5 });
    }
    const { body, attempts } = batch.messages[0];
    if (body === "all" && attempts === 1) batch.retryAll({ delaySeconds: -5 });
  },
};
"#;

/// The broker once refused the settlement of the whole batch, so what was done
/// came again too, once its lease had ended.
#[tokio::test]
async fn a_negative_retry_delay_is_none() {
    let env = [
        // A lease takes both of them and a second more.
        ("CELLD_HANDLER_BUDGET_S", "3"),
        ("CELLD_OPERATION_DEADLINE_MS", "3000"),
    ];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    assert_eq!(dev.get("/").await.0, 200);
    tokio::time::sleep(Duration::from_secs(4)).await;
    let log = dev.log();
    for body in ["again", "all"] {
        assert!(
            log.contains(&format!("got {body} attempt 2.")),
            "{body}: {log}"
        );
    }
    tokio::time::sleep(Duration::from_secs(8)).await;
    let log = dev.log();
    let got = ["done", "again", "all"].map(|body| log.matches(&format!("got {body} ")).count());
    assert_eq!(got, [1, 2, 2], "{log}");
}
