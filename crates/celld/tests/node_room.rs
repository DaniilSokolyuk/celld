// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An isolate over its limit ends when the node comes near the end of its memory, and the
//! node goes on: see `node_room.rs`.

mod support;

use std::time::Duration;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"greedy", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "compatibility_flags":["nodejs_compat"],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
import { gunzipSync, gzipSync } from "node:zlib";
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
    if (pathname === "/keep") {
      // Results of the host, and copies that V8 makes for it, until nothing is left.
      const kept = [];
      try {
        const data = full(20);
        const zipped = gzipSync(data);
        const algorithm = { name: "AES-CTR", length: 256 };
        const key = await crypto.subtle.generateKey(algorithm, true, ["encrypt"]);
        const how = { name: "AES-CTR", counter: new Uint8Array(16), length: 64 };
        const make = {
          encrypt: () => crypto.subtle.encrypt(how, key, data),
          clone: () => structuredClone(data),
          slice: () => data.slice(),
          gunzip: () => gunzipSync(zipped),
        }[new URL(request.url).searchParams.get("by")];
        for (;;) kept.push(await make());
      } catch (error) { return new Response(`${error.name}: ${error.message}`); }
    }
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
    Dev::start(CONFIG, WORKER, &[("CELLD_MEMORY_LIMIT_MB", NODE_MB)]).await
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

/// V8 ends the process when the host asks it for a buffer that it cannot have. So the host
/// makes its own, and what V8 copies fails in JavaScript.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_of_the_host_do_not_end_the_node() {
    let dev = start().await;
    // A program that is not optimized encrypts a few MB in a second.
    let patient = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(200))
        .build()
        .unwrap();
    for by in ["clone", "slice", "encrypt", "gunzip", "clone", "slice"] {
        let answer = patient.get(format!("{}/keep?by={by}", dev.url)).send();
        let answer = answer
            .await
            .unwrap_or_else(|error| panic!("{by}: {error}\n{}", dev.log()));
        let answer = (answer.status().as_u16(), answer.text().await.unwrap());
        let refused = "RangeError: Array buffer allocation failed";
        let answers = [(200, refused), (503, "Worker exceeded resource limits")];
        assert!(
            answers.contains(&(answer.0, &answer.1)),
            "{by}: {answer:?}\n{}",
            dev.log()
        );
        assert_eq!(dev.get("/").await, (200, "ok".into()), "{by}");
    }
    assert!(ended(&dev) > 0, "{}", dev.log());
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
