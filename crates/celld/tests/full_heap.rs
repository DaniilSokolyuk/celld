// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! JavaScript that fills the V8 heap of its isolate ends, with all that runs in the
//! isolate, and the next request runs in another one. V8 aborted the whole node.

mod support;

use std::time::{Duration, Instant};

use celld::ws_client;
use fastwebsockets::{Frame, OpCode};
use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"full", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// Fills the heap in one turn, whatever it catches. `reserve` ends between one and two
/// times the limit.
const FILL: &str = r#"
const fill = (kind) => {
  for (;;) {
    try {
      const kept = [];
      if (kind === "array") for (;;) kept.push({ n: kept.length });
      if (kind === "map") for (const map = new Map(); ;) map.set({}, {});
      if (kind === "string") for (let i = 0; ; i++) kept.push(("x" + i).repeat(1 << 16).split("").join("-"));
      if (kind === "concat") for (let text = "x", i = 0; ; i++) { text += i; kept.push(text); }
      if (kind === "json") {
        const text = "[" + '{"a":[1,2]},'.repeat(2e6) + "1]";
        for (;;) kept.push(JSON.parse(text));
      }
      if (kind === "large") for (;;) kept.push(new Array(40e6).fill(1.5));
      if (kind === "reserve") { for (let n = 0; n < 1.6e6; n++) kept.push({ n }); return "ended well"; }
    } catch {}
  }
};
"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const isolate = { id: undefined };
const here = () => (isolate.id ??= crypto.randomUUID());
const wait = (ms) => new Promise((done) => setTimeout(done, ms));

const child = `import { DurableObject } from "cloudflare:workers"; ${CODE}
let id;
const here = () => (id ??= crypto.randomUUID());
export class Child extends DurableObject {
  sql = this.ctx.storage.sql;
  constructor(ctx, env) {
    super(ctx, env);
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  fill(kind) { this.sql.exec("INSERT INTO kept VALUES ('before')"); return fill(kind); }
  look() { return { isolate: here(), rows: this.sql.exec("SELECT value FROM kept").toArray().length }; }
}
export default { fetch(request) {
  const kind = new URL(request.url).pathname.slice(1);
  return new Response(kind === "look" ? here() : fill(kind));
} };`;
const load = (env, name = "child", start = "") => env.LOADER.get(name, () => ({
  compatibilityDate: "2026-01-01", mainModule: "child.js", modules: { "child.js": child + start },
}));

export class Room extends DurableObject {
  sql = this.ctx.storage.sql;
  constructor(ctx, env) {
    super(ctx, env);
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  add(value) { this.sql.exec("INSERT INTO kept VALUES (?)", value); }
  look() {
    const rows = this.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    return { isolate: here(), rows: rows.map((row) => row.value) };
  }
  async slow() { this.add("slow"); await wait(20000); return "slow ended"; }
  fill(kind) { this.add("before"); return fill(kind); }
  transaction(kind) {
    return this.ctx.storage.transaction(async () => { this.add("undone"); await wait(5); fill(kind); });
  }
  async later(kind) { this.add("before"); await wait(5); fill(kind); }
  arm() { return this.ctx.storage.setAlarm(Date.now()); }
  alarm({ retryCount }) { this.add(`alarm ${retryCount}`); if (retryCount === 0) fill("array"); }
  // Each isolate of the Worker has a loaded one of its own, and an object has one isolate.
  async loaded(what) {
    return await (await load(this.env).getEntrypoint().fetch(`http://child/${what}`)).text();
  }
  child(call, kind) {
    const start = () => ({ class: load(this.env).getDurableObjectClass("Child") });
    return this.ctx.facets.get("child", start)[call](kind);
  }
  fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    if (request.url.endsWith("/hibernatable")) this.ctx.acceptWebSocket(server);
    else server.accept();
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, text) { ws.send(`${text} heard`); }
}

export default {
  async fetch(request, env) {
    const [, where, what, ...rest] = new URL(request.url).pathname.split("/");
    if (where === "worker") {
      if (what === "slow") { await wait(20000); return new Response("slow ended"); }
      if (what === "mark") return new Response("mine", { headers: { "x-celld-error": "memory" } });
      return new Response(what ? fill(what) : here());
    }
    if (where === "through") return new Response(await env.ROOM.getByName("through").fill(what));
    if (where === "sockets") return env.ROOM.getByName(what).fetch(request);
    try {
      if (where === "loaded") {
        const answer = await load(env).getEntrypoint().fetch(`http://child/${what}`);
        return Response.json(await answer.text());
      }
      if (where === "greedy") {
        const greedy = load(env, "greedy", '; fill("array");').getEntrypoint();
        return Response.json(await (await greedy.fetch("http://child/look")).text());
      }
      if (where === "d1") {
        await env.DB.exec("CREATE TABLE IF NOT EXISTS t (a)");
        // A small blob is little in the answer and several objects in the heap.
        const blobs = Array.from({ length: 10 }, (_, n) => `zeroblob(1) AS b${n}`).join();
        if (what) await env.DB.prepare(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ${what})
          INSERT INTO t SELECT 1 FROM c RETURNING ${blobs}`).run();
        return Response.json(await env.DB.prepare("SELECT count(*) AS n FROM t").first("n"));
      }
      return Response.json((await env.ROOM.getByName(where)[what](...rest)) ?? null);
    } catch (error) {
      const { message, retryable, overloaded, durableObjectReset, remote } = error;
      return Response.json({ message, retryable, overloaded, durableObjectReset, remote }, { status: 500 });
    }
  },
};
"#;

async fn start() -> Dev {
    let code = serde_json::to_string(FILL).unwrap();
    let worker = format!("const CODE = {code};\n{FILL}\n{WORKER}");
    Dev::start(CONFIG, &worker, &[("CELLD_V8_HEAP_LIMIT_MB", "64")]).await
}

async fn ask(dev: &Dev, path: &str) -> Value {
    let (_, body) = dev.get(path).await;
    serde_json::from_str(&body).unwrap_or_else(|_| panic!("{path}: {body}\n{}", dev.log()))
}

fn reset(whose: &str) -> Value {
    json!({
        "message": format!("{whose}'s isolate exceeded its memory limit and was reset."),
        "overloaded": true, "durableObjectReset": true, "remote": true,
    })
}

/// The answer of the node for a Worker, as Cloudflare's error 1102.
async fn assert_worker_ends(dev: &Dev, path: &str) {
    let answer = reqwest::get(format!("{}{path}", dev.url)).await;
    let answer = answer.unwrap_or_else(|error| panic!("{path}: {error}\n{}", dev.log()));
    assert_eq!(answer.status(), 503, "{path}");
    assert_eq!(answer.headers()["x-celld-error"], "memory", "{path}");
    assert_eq!(
        answer.text().await.unwrap(),
        "Worker exceeded resource limits"
    );
}

const KINDS: [&str; 6] = ["array", "map", "string", "concat", "json", "large"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_ends_and_the_next_request_gets_another_isolate() {
    let dev = start().await;
    let mut isolates = vec![dev.get("/worker").await.1];
    for kind in KINDS {
        assert_worker_ends(&dev, &format!("/worker/{kind}")).await;
        let (status, isolate) = dev.get("/worker").await;
        assert_eq!(status, 200, "{isolate}");
        assert!(!isolates.contains(&isolate), "{kind}: the isolate goes on");
        isolates.push(isolate);
    }
    // A request beside it ends with it, long before it would have answered.
    let started = Instant::now();
    let beside = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_worker_ends(&dev, "/worker/array").await;
    };
    tokio::join!(assert_worker_ends(&dev, "/worker/slow"), beside);
    assert!(started.elapsed() < Duration::from_secs(15));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_that_ends_in_the_reserve_answers() {
    let dev = start().await;
    let isolate = ask(&dev, "/room/look").await["isolate"].clone();
    for _ in 0..3 {
        assert_eq!(dev.get("/worker/reserve").await, (200, "ended well".into()));
        assert_eq!(ask(&dev, "/room/fill/reserve").await, "ended well");
    }
    // An isolate in its reserve reads no rows until its garbage is collected.
    let kept = json!({ "isolate": isolate, "rows": ["before", "before", "before"] });
    let deadline = Instant::now() + Duration::from_secs(10);
    while ask(&dev, "/room/look").await != kept {
        assert!(Instant::now() < deadline, "{}", dev.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_is_reset_and_keeps_what_it_committed() {
    let dev = start().await;
    let mut rows = Vec::new();
    for kind in KINDS {
        let before = ask(&dev, "/room/look").await;
        assert_eq!(
            ask(&dev, &format!("/room/fill/{kind}")).await,
            reset("Durable Object")
        );
        rows.push("before");
        // At once, and in an isolate of its own.
        let after = ask(&dev, "/room/look").await;
        assert_ne!(after["isolate"], before["isolate"], "{kind}");
        assert_eq!(after["rows"], json!(rows), "{kind}");
    }
    for call in ["transaction/array", "transaction/large", "transaction/map"] {
        assert_eq!(
            ask(&dev, &format!("/room/{call}")).await,
            reset("Durable Object")
        );
        assert_eq!(ask(&dev, "/room/look").await["rows"], json!(rows), "{call}");
    }
    assert_eq!(
        ask(&dev, "/room/later/array").await,
        reset("Durable Object")
    );
    // An error that a Worker lets through is its own.
    let (status, body) = dev.get("/through/array").await;
    assert_eq!(status, 500, "{body}");
    let mine = reqwest::get(format!("{}/worker/mark", dev.url))
        .await
        .unwrap();
    assert!(!mine.headers().contains_key("x-celld-error"));
}

/// New objects go to the isolate that has the most, and wait there for the turn that fills
/// it. They failed to start, and their alarms waited for 20 seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_starts_in_an_isolate_that_fills_up_starts_in_another() {
    let dev = start().await;
    ask(&dev, "/room/look").await;
    let starts = (0..12).map(|n| {
        let dev = &dev;
        async move {
            tokio::time::sleep(Duration::from_millis(40 * n)).await;
            ask(dev, &format!("/new-{n}/look")).await
        }
    });
    let starts = futures_util::future::join_all(starts);
    let (filled, looks) = tokio::join!(ask(&dev, "/room/fill/map"), starts);
    assert_eq!(filled, reset("Durable Object"));
    for look in looks {
        // One that had started already is reset like any neighbour.
        let started = look["rows"] == json!([]) || look == reset("Durable Object");
        assert!(started, "{look}\n{}", dev.log());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_that_fills_the_heap_runs_again() {
    let dev = start().await;
    assert_eq!(ask(&dev, "/room/arm").await, Value::Null);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let look = ask(&dev, "/room/look").await;
        if look["rows"] == json!(["alarm 0", "alarm 1"]) {
            break;
        }
        assert!(Instant::now() < deadline, "{look}\n{}", dev.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_of_d1_ends_and_the_database_goes_on() {
    let dev = start().await;
    let error = ask(&dev, "/d1/60000").await;
    assert_eq!(
        error["message"],
        "D1_ERROR: D1 DB's isolate exceeded its memory limit and was reset."
    );
    // The transaction had been committed when the answer did not fit.
    assert_eq!(ask(&dev, "/d1").await, 60_000);
    assert_eq!(ask(&dev, "/d1/3").await, 60_003);
}

/// How often a call has loaded a Worker again.
fn loads(dev: &Dev) -> usize {
    dev.log().matches("loaded_worker_loads_again").count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_worker_starts_again_with_the_next_call() {
    let dev = start().await;
    // To the Worker itself the error is no reset of an object.
    assert_eq!(
        ask(&dev, "/loaded/array").await,
        json!({ "message": "Worker has exceeded memory limit.", "overloaded": true })
    );
    let parent = ask(&dev, "/room/look").await;
    let mut isolates = vec![ask(&dev, "/room/loaded/look").await];
    for (round, kind) in KINDS[..4].iter().enumerate() {
        assert_eq!(
            ask(&dev, &format!("/room/loaded/{kind}")).await,
            json!({ "message": "Worker has exceeded memory limit.", "overloaded": true, "remote": true })
        );
        // Nothing loads it before a call needs it, and one load is enough for ten.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(loads(&dev), round, "{kind}");
        let calls = (0..10).map(|_| ask(&dev, "/room/loaded/look"));
        let answers = futures_util::future::join_all(calls).await;
        assert!(answers.iter().all(|id| *id == answers[0]), "{answers:?}");
        assert!(!isolates.contains(&answers[0]), "{answers:?}");
        isolates.push(answers[0].clone());
        assert_eq!(loads(&dev), round + 1, "{kind}");
    }
    assert_eq!(ask(&dev, "/room/look").await, parent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_facet_of_a_loaded_worker_is_reset_alone() {
    let dev = start().await;
    let parent = ask(&dev, "/room/look").await;
    let mut before = ask(&dev, "/room/child/look").await;
    for rows in 1..=3 {
        assert_eq!(
            ask(&dev, "/room/child/fill/array").await,
            reset("Durable Object")
        );
        let after = ask(&dev, "/room/child/look").await;
        assert_ne!(after["isolate"], before["isolate"]);
        assert_eq!(after["rows"], rows, "{after}");
        before = after;
    }
    assert_eq!(ask(&dev, "/room/look").await, parent, "the parent goes on");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_worker_that_fills_the_heap_does_not_load_in_a_loop() {
    let dev = start().await;
    // At its start: it fails once, and then each call without another load.
    for _ in 0..5 {
        let error = ask(&dev, "/greedy").await;
        assert_eq!(error["message"], "Script startup exceeded memory limits.");
    }
    assert_eq!(loads(&dev), 0);
    // In each call: a load for each, and no memory that stays.
    let mut held = Vec::new();
    for _ in 0..20 {
        let error = ask(&dev, "/loaded/array").await;
        assert_eq!(error["message"], "Worker has exceeded memory limit.");
        held.push(dev.memory());
    }
    eprintln!("MiB after each: {held:?}");
    assert_eq!(loads(&dev), 19);
    assert!(held[19] < held[5] + 150, "{held:?}");
}

async fn connect(dev: &Dev, path: &str) -> ws_client::Connection {
    let url = format!("ws://127.0.0.1:{}{path}", dev.port);
    let connected = ws_client::connect(&url, Default::default()).await;
    connected.ok().expect("the socket opens")
}

/// What comes next on the socket: a text, or how it closed.
async fn hear(client: &mut ws_client::Connection) -> String {
    let answer = tokio::time::timeout(Duration::from_secs(10), client.socket.read_frame()).await;
    match answer.expect("the socket is silent") {
        Err(_) => "closed 1006".into(),
        Ok(frame) if frame.opcode == OpCode::Close => {
            let code = (frame.payload.get(..2)).map_or(1005, |c| u16::from_be_bytes([c[0], c[1]]));
            format!("closed {code}")
        }
        Ok(frame) => String::from_utf8_lossy(&frame.payload).into_owned(),
    }
}

/// The objects share an isolate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_neighbour_is_reset_and_keeps_its_hibernatable_socket() {
    let dev = start().await;
    let first = ask(&dev, "/room/look").await["isolate"].clone();
    assert_eq!(ask(&dev, "/beside/look").await["isolate"], first);
    let mut hibernatable = connect(&dev, "/sockets/beside/hibernatable").await;
    let mut regular = connect(&dev, "/sockets/beside/regular").await;
    let fill = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        ask(&dev, "/room/fill/array").await
    };
    let (slow, filled) = tokio::join!(ask(&dev, "/beside/slow"), fill);
    assert_eq!(slow, reset("Durable Object"));
    assert_eq!(filled, reset("Durable Object"));
    let look = ask(&dev, "/beside/look").await;
    assert_ne!(look["isolate"], first);
    assert_eq!(look["rows"], json!(["slow"]));
    assert_eq!(hear(&mut regular).await, "closed 1006");
    let frame = Frame::text(b"hello".to_vec().into());
    hibernatable.socket.write_frame(frame).await.unwrap();
    assert_eq!(hear(&mut hibernatable).await, "hello heard");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn twenty_in_a_row_leave_no_memory_behind() {
    let dev = start().await;
    ask(&dev, "/room/look").await;
    let mut held = Vec::new();
    for round in 0..20 {
        let path = ["/worker/array", "/room/fill/array"][round % 2];
        let (status, body) = dev.get(path).await;
        assert!(status >= 500, "{path}: {body}\n{}", dev.log());
        tokio::time::sleep(Duration::from_millis(300)).await;
        held.push(dev.memory());
    }
    eprintln!("MiB after each: {held:?}");
    let freed = dev.log().matches("isolate freed").count();
    assert!(freed >= 18, "{freed} of 20 isolates went\n{}", dev.log());
    assert!(held[19] < held[5] + 150, "{held:?}");
}
