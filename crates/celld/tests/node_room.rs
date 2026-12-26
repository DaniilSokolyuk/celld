// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An isolate over its limit ends when the node comes near the end of its memory, and the
//! node goes on: see `node_room.rs`.

mod support;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"greedy", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const full = (mib) => new Uint8Array(mib << 20).fill(1);
const room = (env) => env.ROOM.get(env.ROOM.idFromName("a"));

export class Room extends DurableObject {
  held = [];
  born = crypto.randomUUID();
  async fetch(request) {
    if (new URL(request.url).pathname === "/buffers") {
      const held = full(25);
      await wait(1_000);
      return new Response(String(held.length));
    }
    const mib = Number(new URL(request.url).searchParams.get("hold"));
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t (n)");
    this.ctx.storage.sql.exec("INSERT INTO t VALUES (1)");
    for (let n = 0; n < mib; n += 10) { this.held.push(full(10)); await wait(1); }
    const { rows } = this.ctx.storage.sql.exec("SELECT count(*) AS rows FROM t").one();
    return Response.json({ born: this.born, rows });
  }
}

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/heap") for (const kept = []; ; ) kept.push({ n: kept.length });
    if (pathname === "/large") {
      try { return new Response(String(full(2_000).length)); }
      catch (error) { return new Response(`${error.name}: ${error.message}`); }
    }
    if (["/room", "/buffers"].includes(pathname)) return room(env).fetch(request);
    return new Response("ok");
  },
};
"#;

/// A program that is not optimized has 150 MB before it does anything.
const NODE_MB: &str = "500";

async fn start() -> Dev {
    Dev::start(CONFIG, WORKER, &[("CELLD_MAX_RSS_MB", NODE_MB)]).await
}

fn ended(dev: &Dev) -> usize {
    dev.log().matches("isolate_ended_for_the_node").count()
}

/// The heap gets no second time its limit when the node does not have it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_heap_that_grows_ends_its_isolate_ten_times() {
    let dev = start().await;
    for turn in 0..10 {
        let (status, body) = dev.get("/heap").await;
        assert_eq!(
            (status, body.as_str()),
            (503, "Worker exceeded resource limits"),
            "{turn}"
        );
        assert_eq!(
            dev.get("/").await,
            (200, "ok".into()),
            "{turn}\n{}",
            dev.log()
        );
    }
}

/// Each of them is below the limit, and together they are not. They are for one object,
/// because Workers can have an isolate for each request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_that_hold_too_much_together_end_their_isolate() {
    let dev = start().await;
    for turn in 0..10 {
        let calls = (0..16).map(|_| dev.get("/buffers"));
        for (status, body) in futures_util::future::join_all(calls).await {
            // The one that asks when nothing is left gets the error of its own buffer.
            let refused = [
                "Durable Object's isolate exceeded its memory limit and was reset.",
                "RangeError: Array buffer allocation failed",
            ];
            match status {
                200 => assert_eq!(body, "26214400"),
                _ => assert!(
                    refused.iter().any(|why| body.contains(why)),
                    "{turn}: {body}"
                ),
            }
        }
        assert_eq!(
            dev.get("/").await,
            (200, "ok".into()),
            "{turn}\n{}",
            dev.log()
        );
    }
    assert!(ended(&dev) > 0, "{}", dev.log());
}

/// JavaScript can catch this one, and the isolate goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_buffer_larger_than_the_node_is_refused() {
    let dev = start().await;
    let refused = "RangeError: Array buffer allocation failed".to_owned();
    for _ in 0..5 {
        assert_eq!(dev.get("/large").await, (200, refused.clone()));
    }
    assert_eq!(ended(&dev), 0, "{}", dev.log());
}

/// The object starts again with what it has stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_holds_too_much_starts_again() {
    let dev = start().await;
    let ask = async |path: &str| {
        let (status, body) = dev.get(path).await;
        let answer = serde_json::from_str::<serde_json::Value>(&body);
        (status, answer.unwrap_or(body.into()))
    };
    let (_, before) = ask("/room").await;
    let (status, failed) = ask("/room?hold=600").await;
    assert_ne!(status, 200, "{failed}");
    let (status, after) = ask("/room").await;
    assert_eq!((status, &after["rows"]), (200, &3.into()), "{after}");
    assert_ne!(after["born"], before["born"]);
    assert_eq!(ended(&dev), 1, "{}", dev.log());
}
