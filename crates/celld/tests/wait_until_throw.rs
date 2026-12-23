// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What a handler gives to `waitUntil` before it throws runs to its end, for
//! every kind of event, and the failure stays a failure.

// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::{Duration, Instant};

use serde_json::Value;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"throws", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"LOG","class_name":"Log"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Log"]}],
  "worker_loaders":[{"binding":"LOADER"}],
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[{"queue":"jobs","max_batch_timeout":0,"max_retries":1}]
  }
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
const log = (env, line) => env.LOG.getByName("log").add(line);

export class Log extends DurableObject {
  lines = [];
  add(line) { this.lines.push(line); }
  read() { return this.lines; }
}

export class Tail extends WorkerEntrypoint {
  async tail(events) {
    for (const event of events) await log(this.env, ["tail", event]);
  }
}

const LOADED = `export default {
  async fetch(request, env, ctx) {
    ctx.waitUntil(new Promise((done) => setTimeout(done, 500)).then(() => console.log("late")));
    throw new Error("the loaded Worker threw");
  },
};`;

export default {
  async fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    if (pathname === "/log") return Response.json(await env.LOG.getByName("log").read());
    if (pathname === "/queue") {
      await env.JOBS.send("job");
      return new Response("sent");
    }
    if (pathname === "/tail") {
      const worker = env.LOADER.get("loaded", () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "loaded.js",
        modules: { "loaded.js": LOADED },
        tails: [ctx.exports.Tail()],
      }));
      return worker.getEntrypoint().fetch(request);
    }
    // Longer than the budget of a handler, which is for the answer alone.
    ctx.waitUntil(sleep(4000).then(() => log(env, [pathname])));
    if (pathname === "/left") await sleep(1000);
    throw new Error("the Worker threw");
  },
  async queue(batch, env, ctx) {
    const attempt = batch.messages[0].attempts;
    ctx.waitUntil(sleep(500).then(() => log(env, ["queue", attempt])));
    throw new Error("the consumer threw");
  },
};
"#;

/// Read the log until it has an entry for each of `wanted`.
async fn logged(dev: &Dev, wanted: &[Value]) -> Vec<Value> {
    let started = Instant::now();
    loop {
        let (_, body) = dev.get("/log").await;
        let lines: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
        let has = |entry: &Value| {
            let entry = entry.as_array().unwrap();
            lines
                .iter()
                .any(|line| line.as_array().unwrap().starts_with(entry))
        };
        if wanted.iter().all(has) {
            return lines;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{body}\n{}",
            dev.log()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn every_event_that_throws_keeps_its_work() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_HANDLER_BUDGET_S", "2")]).await;
    let began = Instant::now();
    let (status, said) = dev.get("/throw").await;
    assert_eq!(status, 500, "{said}");
    assert!(
        began.elapsed() < Duration::from_secs(3),
        "the answer waited"
    );
    // This client is gone when the handler throws.
    let left = tokio::time::timeout(Duration::from_millis(300), dev.get("/left")).await;
    assert!(left.is_err(), "{left:?}");
    assert_eq!(dev.get("/queue").await.0, 200);
    assert_eq!(dev.get("/tail").await.0, 500);
    let lines = logged(
        &dev,
        &[
            serde_json::json!(["/throw"]),
            serde_json::json!(["/left"]),
            serde_json::json!(["queue", 1]),
            serde_json::json!(["queue", 2]),
            serde_json::json!(["tail"]),
        ],
    )
    .await;
    // The report comes after the work, and still says that the event failed.
    let report = &lines.iter().find(|line| line[0] == "tail").unwrap()[1];
    assert_eq!(report["outcome"], "exception", "{report}");
    let error = &report["exceptions"][0]["message"];
    assert!(
        error.as_str().unwrap().contains("the loaded Worker threw"),
        "{report}"
    );
    assert_eq!(report["logs"][0]["message"][0], "late", "{report}");
}
