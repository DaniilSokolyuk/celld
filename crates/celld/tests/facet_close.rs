// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The close of an aborted facet can last: it waits for a turn in the isolate of
//! the facet, or of a facet below it, and a loaded Worker can be busy there.

use std::time::{Duration, Instant};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"facets", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "durable_objects":{"bindings":[{"name":"ROOT","class_name":"Root"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Root"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const LOADED = `
  import { DurableObject } from "cloudflare:workers";
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  export class Loaded extends DurableObject {
    // Keep the isolate, so that a close has to wait for its turn.
    busy(ms) { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms); }
    // The same, after the answer: no event of a caller waits for this one.
    busyLater(ms) { this.ctx.waitUntil(sleep(300).then(() => this.busy(ms))); }
    churn(name) {
      this.ctx.waitUntil((async () => {
        for (let i = 1; i < 200; i++) {
          this.ctx.storage.kv.put("churn", name + ":" + i);
          await sleep(20);
        }
      })());
      return name;
    }
    churned() { return this.ctx.storage.kv.get("churn") ?? "nothing"; }
  }
`;

const loaded = (that) => that.ctx.facets.get("loaded", () => ({
  class: that.env.LOADER.get("loaded", () => ({
    compatibilityDate: "2026-01-01",
    mainModule: "loaded.js",
    modules: { "loaded.js": LOADED },
  })).getDurableObjectClass("Loaded"),
}));

// Return while the facet is busy.
async function occupy(that, ms) {
  await loaded(that).churned();
  loaded(that).busy(ms).catch(() => {});
  await sleep(500);
}

// Evaluated once in each isolate, so it names the one an object runs in.
let isolate;

export class Middle extends DurableObject {
  async busyLater(ms) { await loaded(this).busyLater(ms); }
}

export class Root extends DurableObject {
  held = [];
  async fetch(request) {
    const url = new URL(request.url);
    const ms = Number(url.searchParams.get("ms"));
    const middle = () =>
      this.ctx.facets.get("middle", () => ({ class: this.ctx.exports.Middle }));
    try {
      switch (url.pathname) {
        case "/isolate": return new Response(isolate ??= crypto.randomUUID());
        case "/below":
          await middle().busyLater(ms);
          await sleep(600);
          this.ctx.abort(new Error("stopped"));
        case "/fill":
          for (let i = 0; i < 100; i++) this.held.push(new Array(128 * 1024).fill(i + 0.5));
          return new Response("full");
        case "/first":
          await occupy(this, ms);
          await this.ctx.blockConcurrencyWhile(() => { throw new Error("stopped"); });
        case "/next": {
          // This instance knows nothing of the first run, whose close goes on. The
          // second run waits for it in the host, and is aborted there.
          const second = loaded(this).churn("second").then(() => "ran", () => "refused");
          await sleep(100);
          this.ctx.facets.abort("loaded", new Error("two"));
          const third = await loaded(this).churned();
          await sleep(500);
          return Response.json([await second, third, await loaded(this).churned()]);
        }
      }
    } catch (error) {
      return new Response("error: " + error.message, { status: 500 });
    }
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/worker") return new Response("ok");
    return env.ROOT.getByName("one").fetch(request);
  },
};
"#;

/// A node whose root was stopped while the facet two levels below is busy, and has
/// left its full isolate since. `None` if the busy child blocked a thread of the
/// node that the root itself needs: nothing moves then.
async fn moved_while_closing(busy: Instant) -> Option<Dev> {
    let node = Dev::start(CONFIG, WORKER, &[("CELLD_V8_HEAP_LIMIT_MB", "64")]).await;
    let first = node.get("/isolate").await.1;
    let moved = async {
        // Longer than the 30 seconds between two passes that free empty isolates.
        let stopped = node.get("/below?ms=36000").await;
        assert!(stopped.1.contains("stopped"), "{stopped:?}\n{}", node.log());
        let _ = node.get("/fill").await;
        while node.get("/isolate").await.1 == first {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    // Requests on the way keep other threads awake, for the timers and sockets.
    let traffic = async {
        loop {
            futures_util::future::join_all((0..8).map(|_| node.get("/worker"))).await;
        }
    };
    let moved = futures_util::future::select(Box::pin(moved), Box::pin(traffic));
    let moved = tokio::time::timeout(Duration::from_secs(8), moved)
        .await
        .is_ok();
    eprintln!("moved: {} after {:?}", moved, busy.elapsed());
    moved.then_some(node)
}

/// The close waits for a busy facet of a loaded Worker. The root leaves its isolate
/// meanwhile, and the close then has its last turn there. An isolate that is gone
/// by then ends the process of a release build.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_keeps_the_isolate_that_it_returns_to() {
    let mut attempt = 0;
    let (node, busy) = loop {
        let busy = Instant::now();
        if let Some(node) = moved_while_closing(busy).await {
            break (node, busy);
        }
        attempt += 1;
        assert!(attempt < 8, "the root never moved while its facet was busy");
    };
    tokio::time::sleep(Duration::from_secs(42).saturating_sub(busy.elapsed())).await;
    let log = node.log();
    assert!(!log.contains("after it was freed"), "{log}");
    assert_eq!(node.get("/worker").await.0, 200);
}

/// One run at a time has the database of a facet, also when a run is aborted
/// that still waits for the end of the run before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aborted_run_that_waits_does_not_start() {
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    let stopped = node.get("/first?ms=3000").await;
    assert!(stopped.1.contains("stopped"), "{stopped:?}\n{}", node.log());
    let runs = node.get("/next").await;
    let expected = r#"["refused","nothing","nothing"]"#;
    assert_eq!(runs, (200, expected.to_string()), "{}", node.log());
}
