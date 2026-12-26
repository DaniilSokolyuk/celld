// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A load without a free place unloads the Worker without work that was not called for the
//! longest time. The app got an error for each new Worker until the node was restarted.

mod support;

use std::time::{Duration, Instant};

use celld::ws_client;
use fastwebsockets::Frame;
use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"places", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const child = `import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
let id, calls = 0;
const look = () => ({ isolate: id ??= crypto.randomUUID(), calls: ++calls, mark: "MARK" });
export class Child extends DurableObject {
  sql = this.ctx.storage.sql;
  constructor(ctx, env) {
    super(ctx, env);
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  add() {
    this.sql.exec("INSERT INTO kept VALUES ('row')");
    return { ...look(), rows: this.sql.exec("SELECT value FROM kept").toArray().length };
  }
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, text) { ws.send(text + " heard"); }
}
export default { async fetch(request, env, ctx) {
  const kind = new URL(request.url).pathname.slice(1);
  if (kind === "slow") await wait(4000);
  if (kind === "slower") await wait(16000);
  if (kind === "after") ctx.waitUntil(wait(4000).then(() => console.log("after ended")));
  if (kind === "stream") {
    let left = 8;
    return new Response(new ReadableStream({ async pull(to) {
      await wait(500);
      if (left-- === 0) to.close(); else to.enqueue(new TextEncoder().encode("part "));
    } }));
  }
  return Response.json(look());
} };`;

let asked = 0, held;
const code = (bytes = 0, mark = "") => {
  asked++;
  return {
    compatibilityDate: "2026-01-01", mainModule: "child.js",
    modules: { "child.js": child.replace("MARK", mark) + "//" + "x".repeat(bytes) },
  };
};
const kept = new Map();
const call = async (stub, kind) => {
  try { return await (await stub.getEntrypoint().fetch("http://child/" + kind)).text(); }
  catch (error) { return JSON.stringify({ error: String(error?.message ?? error) }); }
};

export class Room extends DurableObject {
  child(name) {
    // As large as those that the test of the bound loads.
    const large = () => code(name === "app" ? 1 << 20 : 0);
    const start = () => ({ class: this.env.LOADER.get(name, large).getDurableObjectClass("Child") });
    return this.ctx.facets.get("child", start);
  }
  async add(name) { return await this.child(name).add(); }
  async facet(name, worker, abort) {
    if (abort) this.ctx.facets.abort(name, new Error("new code"));
    const load = () => this.env.LOADER.get(worker, () => code(0, worker));
    const start = () => ({ class: load().getDurableObjectClass("Child") });
    return await this.ctx.facets.get(name, start).add();
  }
  fetch(request) { return this.child(new URL(request.url).pathname.split("/")[3]).fetch(request); }
}

export default { async fetch(request, env, ctx) {
  const url = new URL(request.url);
  const [, what, kind, name] = url.pathname.split("/");
  const bytes = Number(url.searchParams.get("bytes") ?? 0);
  if (what === "get") return new Response(await call(env.LOADER.get(name, () => code(bytes)), kind));
  if (what === "keep") {
    kept.set(name, kind === "get" ? env.LOADER.get(name, () => code(bytes)) : env.LOADER.load(code(bytes)));
    return new Response(await call(kept.get(name), "look"));
  }
  if (what === "kept") return new Response(await call(kept.get(name), kind));
  if (what === "hold") {
    // Touched again and again, or the system could compress it or write it out.
    held = new Uint8Array(Number(kind) << 20);
    ctx.waitUntil((async () => {
      for (let round = 1; round < 60; round++) {
        for (let at = 0; at < held.length; at += 4096) held[at] = round;
        await new Promise((done) => setTimeout(done, 250));
      }
    })());
    return Response.json(held.length);
  }
  if (what === "asked") return Response.json(asked);
  if (what === "many") {
    const errors = [];
    for (let n = Number(kind); n < Number(name); n++) {
      // Held, or the garbage collector could release them before they are too many.
      kept.set("many " + n, env.LOADER.get("many " + n, code));
      const answer = JSON.parse(await call(kept.get("many " + n), "look"));
      if (answer.calls !== 1) errors.push(answer);
    }
    return Response.json(errors);
  }
  const room = env.ROOM.getByName(kind);
  if (what === "facet") {
    const worker = url.searchParams.get("worker");
    return Response.json(await room.facet(name, worker, url.searchParams.has("abort")));
  }
  if (what === "room") return Response.json(await room.add(name));
  if (what === "socket") return room.fetch(request);
  return new Response("what?", { status: 404 });
} };
"#;

/// A node with one isolate for the Worker, so that its variables are there in each request.
async fn start(limit: Option<&str>) -> Dev {
    let mut env = vec![("CELLD_MAX_STATELESS_ISOLATES", "1")];
    env.extend(limit.map(|limit| ("CELLD_MAX_LOADED_WORKERS", limit)));
    Dev::start(CONFIG, WORKER, &env).await
}

async fn ask(dev: &Dev, path: &str) -> Value {
    let (status, body) = dev.get(path).await;
    serde_json::from_str(&body).unwrap_or_else(|_| panic!("{path}: {status} {body}\n{}", dev.log()))
}

/// The part of `GET /state` about loaded Workers.
async fn places(dev: &Dev) -> Value {
    let log = dev.log();
    let after = log.split("celld internal listening on ").nth(1);
    let address = after
        .and_then(|rest| rest.split(' ').next())
        .expect("the node names its internal address");
    let url = format!("http://{address}/state");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let state = client.get(url).send().await.unwrap().text().await.unwrap();
    let state: Value = serde_json::from_str(&state).unwrap();
    state["loaded_workers"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_thousand_workers_in_a_row_load() {
    let dev = start(None).await;
    assert_eq!(places(&dev).await, json!({ "loaded": 0, "limit": 256 }));
    let empty = dev.memory();
    assert_eq!(ask(&dev, "/many/0/100").await, json!([]));
    assert_eq!(places(&dev).await["loaded"], 100);
    let hundred = dev.memory();
    let mut held = Vec::new();
    for from in (100..2000).step_by(100) {
        let path = format!("/many/{from}/{}", from + 100);
        assert_eq!(ask(&dev, &path).await, json!([]), "{path}");
        held.push(dev.memory());
    }
    eprintln!("MiB: empty {empty}, with 100 {hundred}, then after each 100 more {held:?}");
    // One version of a script can have all places but one.
    assert_eq!(places(&dev).await, json!({ "loaded": 255, "limit": 256 }));
    // After 300 all places were taken.
    let (full, last) = (held[1], held[held.len() - 1]);
    assert!(last < full + full / 4, "{held:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_work_keeps_its_place() {
    // Four places for one script.
    let dev = start(Some("5")).await;
    let slow = ask(&dev, "/get/slow/a");
    let others = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        ask(&dev, "/get/after/b").await;
        ask(&dev, "/get/after/c").await;
        let stream = dev.get("/get/stream/d");
        let fifth = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(places(&dev).await, json!({ "loaded": 4, "limit": 5 }));
            ask(&dev, "/get/look/e").await
        };
        tokio::join!(stream, fifth)
    };
    let (slow, (stream, fifth)) = tokio::join!(slow, others);
    let error = fifth["error"].as_str().unwrap_or_default();
    assert!(
        error.starts_with("worker loader: too many loaded workers for script"),
        "{fifth}"
    );
    assert_eq!(slow["calls"], 1, "{slow}");
    assert_eq!(stream.1, "part ".repeat(8));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(dev.log().contains("after ended"), "{}", dev.log());
    // The same Workers without work give way, the one that was called first before the others.
    assert_eq!(ask(&dev, "/get/look/e").await["calls"], 1);
    assert_eq!(ask(&dev, "/get/look/b").await["calls"], 2);
    assert_eq!(ask(&dev, "/get/look/a").await["calls"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_reference_loads_its_worker_again() {
    let dev = start(Some("3")).await;
    for kind in ["get", "load"] {
        let first = ask(&dev, &format!("/keep/{kind}/{kind}")).await;
        assert_eq!(ask(&dev, &format!("/kept/look/{kind}")).await["calls"], 2);
        for other in ["x", "y"] {
            assert!(ask(&dev, &format!("/get/look/{kind}{other}")).await["calls"] == 1);
        }
        let asked = ask(&dev, "/asked").await;
        let again = ask(&dev, &format!("/kept/look/{kind}")).await;
        assert_eq!(again["calls"], 1, "{again}");
        assert_ne!(again["isolate"], first["isolate"]);
        assert_eq!(ask(&dev, "/asked").await, asked, "the node had the code");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_facet_goes_on_after_its_worker_was_unloaded() {
    let dev = start(Some("3")).await;
    let first = ask(&dev, "/room/one/app").await;
    assert_eq!(first["rows"], 1);
    for other in ["x", "y"] {
        assert_eq!(ask(&dev, &format!("/get/look/{other}")).await["calls"], 1);
    }
    let again = ask(&dev, "/room/one/app").await;
    assert_ne!(again["isolate"], first["isolate"]);
    assert_eq!(again["rows"], 2, "{again}");

    // With a socket it stays.
    let url = format!("ws://127.0.0.1:{}/socket/one/app", dev.port);
    let connected = ws_client::connect(&url, Default::default()).await;
    let mut client = connected.ok().expect("the socket opens");
    for other in ["x", "y", "z"] {
        assert_eq!(ask(&dev, &format!("/get/look/{other}")).await["calls"], 1);
    }
    let frame = Frame::text(b"hello".to_vec().into());
    client.socket.write_frame(frame).await.unwrap();
    let heard = tokio::time::timeout(Duration::from_secs(10), client.socket.read_frame());
    let heard = heard.await.expect("the socket is silent").unwrap();
    assert_eq!(&heard.payload[..], b"hello heard");
    assert_eq!(
        ask(&dev, "/room/one/app").await["isolate"],
        again["isolate"]
    );
}

/// Each facet has a Worker of its own: many in one object, and one in each of many.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn facets_of_more_workers_than_places() {
    let dev = start(Some("5")).await;
    for rows in 1..=2 {
        for n in 0..12 {
            for path in [format!("/facet/one/f{n}"), format!("/facet/o{n}/only")] {
                let answer = ask(&dev, &format!("{path}?worker=w{n}")).await;
                assert_eq!(answer["rows"], rows, "{path}: {answer}");
                assert_eq!(answer["mark"], format!("w{n}"), "{path}");
            }
        }
    }
    assert_eq!(places(&dev).await, json!({ "loaded": 4, "limit": 5 }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_facet_gets_new_code_after_an_abort() {
    let dev = start(Some("3")).await;
    let unload = || async {
        for other in ["x", "y"] {
            assert!(ask(&dev, &format!("/get/look/{other}")).await["calls"].is_u64());
        }
    };
    let ask_for = |path: &'static str, mark: &'static str, rows: u64| {
        let dev = &dev;
        async move {
            let answer = ask(dev, path).await;
            assert_eq!(answer["mark"], mark, "{path}: {answer}");
            assert_eq!(answer["rows"], rows, "{path}: {answer}");
        }
    };
    ask_for("/facet/one/f?worker=old", "old", 1).await;
    // A facet that runs keeps its class, also when its Worker was unloaded meanwhile.
    ask_for("/facet/one/f?worker=new", "old", 2).await;
    unload().await;
    ask_for("/facet/one/f?worker=new", "old", 3).await;
    ask_for("/facet/one/f?worker=new&abort", "new", 4).await;
    // The abort of a facet whose Worker is not loaded has nothing to close.
    unload().await;
    ask_for("/facet/one/f?worker=last&abort", "last", 5).await;
}

/// Calls come for Workers in the moment in which they leave.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_call_fails_while_workers_change_places() {
    let dev = start(Some("9")).await;
    let callers = (0..4).map(|caller| {
        let dev = &dev;
        async move {
            let mut errors = Vec::new();
            for round in 0..150_usize {
                let worker = (round * (2 * caller + 1) + caller) % 12;
                let answer = ask(dev, &format!("/keep/get/w{worker}")).await;
                errors.extend(answer.get("error").cloned());
                let answer = ask(dev, &format!("/kept/look/w{worker}")).await;
                errors.extend(answer.get("error").cloned());
            }
            errors
        }
    });
    let errors = futures_util::future::join_all(callers).await.concat();
    assert!(errors.is_empty(), "{}: {errors:?}", errors.len());
    let again = dev.log().matches("loaded_worker_loads_again").count();
    eprintln!("{again} loads again in 1200 calls");
    assert!(again > 100, "{again}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_code_of_unloaded_workers_has_a_bound() {
    const BYTES: usize = 8 << 20;
    let dev = start(Some("3")).await;
    assert_eq!(ask(&dev, "/room/one/app").await["rows"], 1);
    ask(&dev, &format!("/keep/get/g?bytes={BYTES}")).await;
    ask(&dev, &format!("/keep/load/l?bytes={BYTES}")).await;
    // More than 1/16 of the memory of any machine, or 128 MiB.
    for n in 0..20 {
        let answer = ask(&dev, &format!("/keep/get/n{n}?bytes={BYTES}")).await;
        assert_eq!(answer["calls"], 1, "{answer}");
    }
    for name in ["g", "l"] {
        let answer = ask(&dev, &format!("/kept/look/{name}")).await;
        let error = answer["error"].as_str().unwrap_or_default();
        assert!(error.contains("Call get() of the loader"), "{answer}");
    }
    let asked = ask(&dev, "/asked").await.as_u64().unwrap();
    assert_eq!(ask(&dev, "/get/look/g").await["calls"], 1);
    assert_eq!(ask(&dev, "/asked").await, asked + 1);
    // A facet starts again from its callback.
    let again = ask(&dev, "/room/one/app").await;
    assert_eq!((&again["calls"], &again["rows"]), (&json!(1), &json!(2)));
}

/// The application takes the node over its memory limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workers_without_work_leave_a_node_that_needs_memory() {
    let env = [
        ("CELLD_MAX_STATELESS_ISOLATES", "1"),
        ("CELLD_MAX_RSS_MB", "700"),
    ];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    for n in 0..10 {
        ask(&dev, &format!("/get/look/n{n}")).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(places(&dev).await["loaded"], 10, "there is memory enough");
    ask(&dev, "/hold/900").await;
    let slow = async {
        let slow = ask(&dev, "/get/slower/busy").await;
        assert_eq!(slow["calls"], 1, "{slow}");
    };
    // The node looks at its memory every few seconds.
    let others = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let deadline = Instant::now() + Duration::from_secs(14);
        while places(&dev).await["loaded"] != 1 {
            assert!(Instant::now() < deadline, "{}", dev.log());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::join!(slow, others);
    assert_eq!(ask(&dev, "/get/look/n0").await["calls"], 1);
}
