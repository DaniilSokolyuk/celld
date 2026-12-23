// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The facets of an object end with it, when a failed `blockConcurrencyWhile()`
//! resets it and when `ctx.abort()` does. A run that stayed would write to the
//! database of the facet beside the run that the next instance starts.

use std::time::{Duration, Instant};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"facets", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"PARENT","class_name":"Parent"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Parent"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Child extends DurableObject {
  // Write until somebody stops it, in transactions that hold the database.
  churn(name) {
    this.ctx.waitUntil((async () => {
      for (let i = 1; i < 1000; i++) {
        try {
          await this.ctx.storage.transaction(async () => {
            this.ctx.storage.kv.put("churn", name + ":" + i);
            await sleep(400);
          });
        } catch {}
        await sleep(20);
      }
    })());
    return name;
  }
  churned() { return this.ctx.storage.kv.get("churn") ?? "nothing"; }
  async write(value) {
    await this.ctx.storage.transaction(async () => { this.ctx.storage.kv.put("value", value); });
    return value;
  }
}

export class Parent extends DurableObject {
  facet(name, wait) {
    return this.ctx.facets.get(name, async () => {
      if (wait) await sleep(wait);
      return { class: this.ctx.exports.Child };
    });
  }
  async fetch(request) {
    const url = new URL(request.url);
    const name = url.searchParams.get("name");
    const stop = url.searchParams.get("stop");
    try {
      if (url.pathname === "/churn") return new Response(await this.facet(name).churn(name));
      if (url.pathname === "/churned") return new Response(await this.facet(name).churned());
      if (url.pathname === "/write") return new Response(await this.facet(name).write("new"));
      // The facet starts, and the parent ends before it has its class.
      if (url.pathname === "/late") this.facet(name, 300).churn(name).catch(() => {});
      if (stop === "abort") this.ctx.abort(new Error("stopped"));
      await this.ctx.blockConcurrencyWhile(() => { throw new Error("stopped"); });
    } catch (error) {
      return new Response("error: " + error.message, { status: 500 });
    }
  }
}

export default {
  fetch(request, env) { return env.PARENT.getByName("one").fetch(request); },
};
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_takes_its_facets_with_it() {
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    let mut failures = Vec::new();
    for stop in ["reset", "abort"] {
        assert_eq!(node.get(&format!("/churn?name={stop}")).await.1, stop);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let churned = format!("/churned?name={stop}");
        assert!(node.get(&churned).await.1.starts_with(stop));

        let stopped = node.get(&format!("/stop?stop={stop}")).await;
        assert!(stopped.1.contains("stopped"), "{stop}: {stopped:?}");
        // The next run has the database for itself.
        for _ in 0..3 {
            let started = Instant::now();
            let written = node.get(&format!("/write?name={stop}")).await;
            let elapsed = started.elapsed();
            if written.1 != "new" || elapsed > Duration::from_secs(2) {
                failures.push(format!("{stop}: {written:?} after {elapsed:?}"));
            }
        }
        let after = node.get(&churned).await.1;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let later = node.get(&churned).await.1;
        if after != later {
            failures.push(format!("{stop}: the old run went on, {after} to {later}"));
        }

        let name = format!("late-{stop}");
        let stopped = node.get(&format!("/late?name={name}&stop={stop}")).await;
        assert!(stopped.1.contains("stopped"), "{name}: {stopped:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let late = node.get(&format!("/churned?name={name}")).await.1;
        if late != "nothing" {
            failures.push(format!("{name}: it started after the end, {late}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}\n{}", node.log());
}
