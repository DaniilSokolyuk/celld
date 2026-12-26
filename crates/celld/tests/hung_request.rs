// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A request of a Worker that can never answer ends at once, as in workerd. One that
//! something can still wake goes on, whoever that is.

use std::time::{Duration, Instant};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"hangs", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "services":[{"binding":"INNER","service":"hangs","entrypoint":"Inner"},
              {"binding":"SELF","service":"hangs"}],
  "worker_loaders":[{"binding":"LOADER"}],
  "kv_namespaces":[{"binding":"KV","id":"kv"}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const never = () => new Promise(() => {});
const bytes = (text) => new TextEncoder().encode(text);
const cell = (env, name) => env.CELL.get(env.CELL.idFromName(name));

export class Cell extends DurableObject {
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/slow": await sleep(300); break;
      // It answers when its alarm has rung.
      case "/alarm": {
        const rung = new Promise((resolve) => { this.ring = resolve; });
        await this.ctx.storage.setAlarm(Date.now() + 500);
        await rung;
        break;
      }
      // It answers when another request comes.
      case "/wait": await new Promise((resolve) => { this.go = resolve; }); break;
      case "/go": this.go?.(); break;
      case "/never": await never();
    }
    return new Response("ok");
  }
  alarm() { this.ring?.(); }
  async slow() { await sleep(300); return "ok"; }
}
export class Inner extends WorkerEntrypoint {
  async fetch(request) {
    await (request.url.endsWith("/signal") ? aborted(request.signal) : sleep(300));
    return new Response("ok");
  }
  async slow() { await sleep(300); return "ok"; }
  async never() { await never(); }
}

let wake;
const aborted = (signal) => new Promise((resolve) => signal.addEventListener("abort", resolve));
const text = async (answer) => (await answer).text();
const HANGS = {
  // The writer waits for a reader, who gets the stream only afterwards.
  async write() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    await writer.write(bytes("x"));
    writer.close();
    return new Response(readable);
  },
  async identity() {
    const { readable, writable } = new IdentityTransformStream();
    await writable.getWriter().write(bytes("x"));
    return new Response(readable);
  },
  never,
  read: () => new ReadableStream({}).getReader().read(),
  // The client is still there, and leaves only when it has an answer.
  client: (env, ctx, request) => aborted(request.signal),
  // What waitUntil() has does not wake it either, but it has its time first.
  async background(env, ctx) { ctx.waitUntil(sleep(700)); await never(); },
  async afterwards() { await sleep(300); await never(); },
};
const ANSWERS = {
  timer: () => sleep(300),
  kv: async (env) => { await env.KV.put("a", "b"); await env.KV.get("a"); },
  // V8 compiles these 70 MB on its own threads for some looks of the node, and nothing
  // else is on its way.
  compile: async () => {
    const leb = (n) => { const out = []; do { out.push((n & 127) | (n > 127 ? 128 : 0)); n >>= 7; } while (n); return out; };
    const count = 40000, body = [0];
    for (let i = 0; i < 600; i++) body.push(0x41, 1, 0x1a);
    body.push(0x0b);
    const one = [...leb(body.length), ...body];
    const part = (id, head, unit) => {
      const size = head.length + unit.length * count;
      const out = new Uint8Array(1 + leb(size).length + size);
      out.set([id, ...leb(size), ...head]);
      for (let i = 0; i < count; i++) out.set(unit, out.length - unit.length * (count - i));
      return out;
    };
    const module = await new Blob([
      new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0, 1, 4, 1, 0x60, 0, 0]),
      part(3, leb(count), [0]), part(10, leb(count), one),
    ]).arrayBuffer();
    await WebAssembly.compile(module);
  },
  digest: () => crypto.subtle.digest("SHA-256", new Uint8Array(1 << 20)),
  object: (env) => text(cell(env, "slow").fetch("http://cell/slow")),
  rpc: (env) => cell(env, "slow").slow(),
  alarm: (env) => text(cell(env, "alarm").fetch("http://cell/alarm")),
  woken: (env) => text(cell(env, "wait").fetch("http://cell/wait")),
  service: (env) => text(env.INNER.fetch("http://inner/")),
  entrypoint: (env) => env.INNER.slow(),
  self: (env) => text(env.SELF.fetch("http://self/timer")),
  loaded: (env) => text(env.LOADER.get("a", () => ({
    compatibilityDate: "2026-01-01", mainModule: "m.js", modules: { "m.js":
      `export default { async fetch() { await new Promise((r) => setTimeout(r, 300)); return new Response("ok"); } };` },
  })).getEntrypoint().fetch("http://loaded/")),
  // Another request, which still has work, settles the promise of this one.
  other: () => new Promise((resolve) => { wake = resolve; }),
  waker: async () => { await sleep(900); wake?.(); await sleep(50); },
  body: (env, ctx, request) => request.text(),
  timeout: () => aborted(AbortSignal.any([AbortSignal.timeout(300)])),
  // Another Worker waits for the signal of this one.
  handed: async (env) => {
    const controller = new AbortController();
    setTimeout(() => controller.abort(new Error("enough")), 300);
    const { signal } = controller;
    const error = await env.INNER.fetch("http://inner/signal", { signal }).catch((error) => error);
    if (error.message !== "enough") throw error;
  },
  socket: async (env) => {
    const [client, server] = Object.values(new WebSocketPair());
    client.accept();
    server.accept();
    setTimeout(() => server.send("x"), 300);
    await new Promise((resolve) => client.addEventListener("message", resolve));
  },
  // A stream whose writer goes on in the background.
  stream: async (env, ctx) => {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    ctx.waitUntil((async () => {
      for (let i = 0; i < 5; i++) { await sleep(50); await writer.write(bytes("x")); }
      await writer.close();
    })());
    await new Response(readable).text();
  },
  caught: async (env) => {
    const error = await env.INNER.never().catch((error) => error);
    if (!error.message.includes("would never generate a response")) throw error;
  },
};
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const name = url.pathname.slice(1);
    if (name === "go") return cell(env, "wait").fetch("http://cell/go");
    if (name === "object-never") return cell(env, "never").fetch("http://cell/never");
    if (HANGS[name]) return HANGS[name](env, ctx, request);
    await ANSWERS[name]?.(env, ctx, request);
    return new Response("ok");
  },
};"#;

const HUNG: &str = "your Worker's code had hung and would never generate a response";

async fn hangs(dev: &Dev, name: &str) {
    let began = Instant::now();
    let (status, body) = dev.get(&format!("/{name}")).await;
    let took = began.elapsed();
    let log = dev.log();
    assert_eq!(status, 500, "{name}: {body}\n{log}");
    assert!(body.contains(HUNG), "{name}: {body}\n{log}");
    assert!(took < Duration::from_secs(3), "{name}: {took:?}");
}

async fn answers(dev: &Dev, name: &str) {
    let answer = dev.get(&format!("/{name}")).await;
    assert_eq!(answer, (200, "ok".to_owned()), "{name}\n{}", dev.log());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_nothing_can_wake_ends_at_once() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for name in [
        "write",
        "identity",
        "never",
        "client",
        "read",
        "background",
        "afterwards",
    ] {
        hangs(&dev, name).await;
    }
    // Requests that wait for nothing do not keep each other.
    tokio::join!(
        hangs(&dev, "write"),
        hangs(&dev, "never"),
        hangs(&dev, "read"),
        hangs(&dev, "write"),
    );
    answers(&dev, "timer").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_something_can_wake_goes_on() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for name in [
        "timeout",
        "handed",
        "timer",
        "compile",
        "kv",
        "digest",
        "object",
        "rpc",
        "alarm",
        "service",
        "entrypoint",
        "self",
        "loaded",
        "socket",
        "stream",
        "caught",
    ] {
        answers(&dev, name).await;
    }
    let later = |name: &'static str| {
        let dev = &dev;
        async move {
            tokio::time::sleep(Duration::from_millis(700)).await;
            answers(dev, name).await;
        }
    };
    // A promise that another request settles while it still has work.
    tokio::join!(answers(&dev, "waker"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        answers(&dev, "other").await;
    });
    // An object waits without any work of its own until the next request wakes it.
    tokio::join!(answers(&dev, "woken"), later("go"));

    // A client that sends its body slowly.
    let parts = futures_util::stream::unfold(0, |at| async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        (at < 6).then(|| (Ok::<_, std::io::Error>("part"), at + 1))
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let upload = client.post(format!("{}/body", dev.url));
    let upload = upload.body(reqwest::Body::wrap_stream(parts));
    assert_eq!(upload.send().await.unwrap().status(), 200);
}

/// Many requests end and begin while others wait for nothing. None of them gets the error
/// of another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_request_with_work_is_taken_for_a_hung_one() {
    use futures_util::StreamExt;
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let good = [
        "timer",
        "kv",
        "digest",
        "object",
        "rpc",
        "service",
        "entrypoint",
        "self",
        "socket",
        "stream",
    ];
    let calls = futures_util::stream::iter(0..300).map(|at| {
        let dev = &dev;
        async move {
            match at % 10 == 9 {
                // How long it waits depends on the others, so its time is not looked at.
                true => {
                    let (status, body) = dev.get("/write").await;
                    assert!(status == 500 && body.contains(HUNG), "{status} {body}");
                }
                false => answers(dev, good[at % 9 + at / 10 % 2]).await,
            }
        }
    });
    calls.buffer_unordered(24).collect::<Vec<_>>().await;
}

/// As in workerd, an object is not judged: only its budget ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_waits_for_its_budget() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    let began = Instant::now();
    let (status, body) = dev.get("/object-never").await;
    assert_eq!(status, 500, "{body}");
    assert!(
        began.elapsed() >= Duration::from_secs(3),
        "{:?}",
        began.elapsed()
    );
}
