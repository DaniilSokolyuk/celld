// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A facet call waits for a turn on the isolate that its caller also uses.

mod support;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"facet-turns", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"PARENT","class_name":"Parent"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Parent"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Child extends DurableObject {
  echo(i) { return i; }
  async fetch(request) { return new Response(await request.text()); }
}
export class Parent extends DurableObject {
  // The timers give the event turns of its own while the calls wait for theirs.
  async run() {
    const facet = (name) =>
      this.ctx.facets.get(name, () => ({ class: this.ctx.exports.Child }));
    let sum = 0;
    for (let round = 0; round < 20; round++) {
      const work = [];
      for (let i = 0; i < 8; i++) {
        work.push(facet("rpc").echo(i));
        work.push(facet("fetch").fetch("http://facet/", { method: "POST", body: "1" })
          .then(async (response) => Number(await response.text())));
        work.push(new Promise((resolve) => setTimeout(resolve, i % 4, 0)));
      }
      for (const value of await Promise.all(work)) sum += value;
      this.ctx.facets.abort("rpc", new Error("next round"));
    }
    return sum;
  }
}

export default {
  async fetch(request, env) {
    const name = new URL(request.url).pathname;
    return new Response(String(await env.PARENT.getByName(name).run()));
  },
};
"#;

#[tokio::test(flavor = "multi_thread")]
async fn facet_calls_do_not_stop_the_isolate() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let answers = tokio::join!(
        dev.get("/a"),
        dev.get("/b"),
        dev.get("/c"),
        dev.get("/d"),
        dev.get("/e"),
        dev.get("/f"),
    );
    // Each round adds 0 + 1 + ... + 7 from the calls and 8 from the fetches.
    let expected = (200, "720".to_string());
    for answer in <[_; 6]>::from(answers) {
        assert_eq!(answer, expected, "{}", dev.log());
    }
}
