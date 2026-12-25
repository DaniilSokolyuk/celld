// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An object that aborts itself after its answer starts anew with the next call, over
//! RPC as over `fetch()`.

mod support;

use std::time::Duration;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"aborts", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const [, room, call, how] = new URL(request.url).pathname.split("/");
    if (!room) return new Response("ok");
    const stub = env.ROOM.getByName(room);
    try {
      if (call === "fetch") return await stub.fetch(request);
      return new Response(String(await stub[call](how)));
    } catch (error) {
      return new Response(error.message, { status: 500 });
    }
  },
};

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Room extends DurableObject {
  calls = 0;
  count() { return ++this.calls; }
  fetch() { return new Response(String(this.count())); }
  end(how) {
    const abort = () => this.ctx.abort(`ended by ${how}`);
    if (how === "timer") setTimeout(abort, 20);
    if (how === "background") this.ctx.waitUntil(wait(20).then(abort));
    if (how === "block")
      setTimeout(() => this.ctx.blockConcurrencyWhile(async () => {
        throw new Error("ended by block");
      }).catch(() => {}), 20);
    return this.count();
  }
}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_aborts_after_its_answer_starts_anew() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for how in ["timer", "background", "block"] {
        // The object of an ended instance can end again.
        for round in 0..2 {
            let first = dev.get(&format!("/{how}/end/{how}")).await;
            assert_eq!(first, (200, "1".into()), "{how}, round {round}");
            tokio::time::sleep(Duration::from_millis(200)).await;
            let next = dev.get(&format!("/{how}/count")).await;
            assert_eq!(next, (200, "1".into()), "{how}, round {round}, over RPC");
            let next = dev.get(&format!("/{how}/fetch")).await;
            assert_eq!(next, (200, "2".into()), "{how}, round {round}, over fetch");
            assert_eq!(dev.get(&format!("/{how}/end/timer")).await.1, "3");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}
