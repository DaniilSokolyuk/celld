// The tests drive a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A stream given to a Durable Object, a facet, a service binding or a loaded
//! Worker goes there as it is read, and is never whole in memory.

use std::time::{Duration, Instant};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"calls", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "services":[{"binding":"SERVICE","service":"calls","entrypoint":"Target","props":{"a":1}}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

// What each target does with the body, also in a facet and a loaded Worker.
const HANDLE = `
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const handle = async (request, ctx) => {
    const how = new URL(request.url).searchParams.get("how");
    if (how === "ignore") return new Response("ignored");
    if (how === "throw") throw new Error("the target threw");
    if (how === "echo") return new Response(request.body);
    let total = 0;
    const read = async () => {
      for await (const chunk of request.body) {
        total += chunk.byteLength;
        if (how === "slow") await sleep(20);
      }
      return total;
    };
    if (how === "later") {
      ctx.waitUntil(sleep(500).then(read).then(
        (total) => { globalThis.last = "whole " + total; },
        (error) => { globalThis.last = "error " + error.message; }));
      return new Response("answered");
    }
    if (how === "last") return new Response(globalThis.last ?? "none");
    try {
      return new Response("got " + await read());
    } catch (error) {
      globalThis.last = "error " + error.message;
      throw error;
    }
  };`;
const handle = new Function(HANDLE + "return handle;")();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Target extends WorkerEntrypoint {
  fetch(request) { return handle(request, this.ctx); }
}
export class Cell extends DurableObject {
  fetch(request) {
    if (new URL(request.url).pathname !== "/facet") return handle(request, this.ctx);
    const facet = this.ctx.facets.get("f", () => ({
      class: this.env.LOADER.get("f", () => ({
        compatibilityDate: "2026-01-01", mainModule: "m.js",
        modules: { "m.js": `import { DurableObject } from "cloudflare:workers";` + HANDLE +
          `export class Facet extends DurableObject {
             fetch(request) { return handle(request, this.ctx); }
           }` },
      })).getDurableObjectClass("Facet"),
    }));
    // The object's own stream, not the one it got.
    const count = Number(new URL(request.url).searchParams.get("count") ?? 4);
    return facet.fetch(request.url, { method: "POST", body: source(count) });
  }
}

let pulled = 0;
let cancelled = "no";
const source = (count, bytes = 65536, end = (controller) => controller.close(), ms = 0) => {
  pulled = 0;
  cancelled = "no";
  return new ReadableStream({
    async pull(controller) {
      if (ms) await sleep(ms);
      if (pulled === count) return end(controller);
      pulled++;
      controller.enqueue(new Uint8Array(bytes).fill(97));
    },
    cancel(reason) { cancelled = String(reason); },
  }, { highWaterMark: 0 });
};

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const [, to, kind] = url.pathname.split("/");
    if (to === "state") return Response.json({ pulled, cancelled });
    const targets = {
      cell: () => env.CELL.getByName("a"),
      facet: () => env.CELL.getByName("a"),
      service: () => env.SERVICE,
      loaded: () => env.LOADER.get("w", () => ({
        compatibilityDate: "2026-01-01", mainModule: "m.js",
        modules: { "m.js": HANDLE +
          "export default { fetch(request, env, ctx) { return handle(request, ctx); } };" },
      })).getEntrypoint(),
    };
    const count = Number(url.searchParams.get("count") ?? 4);
    const bodies = {
      stream: () => source(count),
      small: () => source(3, 10),
      fails: () => source(count, 65536, () => { throw new RangeError("mine"); }),
      paused: () => source(2, 10, undefined, 100),
      text: () => source(1, 1, (controller) => controller.enqueue("text")),
      none: () => undefined,
    };
    const call = () => targets[to]().fetch(`http://t/${to}${url.search}`, {
      method: "POST", body: bodies[kind](),
    });
    try {
      const response = await call();
      return new Response(await response.text());
    } catch (error) {
      return new Response(`${error.name}: ${error.message}`);
    }
  },
};
"#;

/// Ask until the answer is right, for ten seconds.
async fn until(dev: &Dev, path: &str, right: impl Fn(&str) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let answer = dev.get(path).await.1;
        if right(&answer) {
            return;
        }
        assert!(Instant::now() < deadline, "{path}: {answer}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

const TARGETS: [&str; 4] = ["cell", "facet", "service", "loaded"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_sends_its_body_as_it_is_read() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_V8_HEAP_LIMIT_MB", "64")]).await;
    let mut wrong = Vec::new();
    let mut check = |path: String, answer: (u16, String), expected: &str| {
        // An error of the target carries a note of where it was thrown.
        let text = answer.1.split(" [at ").next();
        if answer.0 != 200 || text != Some(expected) {
            wrong.push(format!("{path}: {answer:?}"));
        }
    };
    for to in TARGETS {
        let path = format!("/{to}/stream");
        check(path.clone(), dev.get(&path).await, "got 262144");
    }
    for to in ["cell", "service", "loaded"] {
        for (path, expected) in [
            ("small", "got 30"),
            ("paused", "got 20"),
            ("none", "got 0"),
            ("small?how=echo", &"a".repeat(30)),
            // The source's own error, whatever the target made of it.
            ("fails", "RangeError: mine"),
            (
                "text",
                "TypeError: This ReadableStream did not return bytes.",
            ),
            (
                "stream?how=throw&count=4000",
                "Error: rejected: Error: the target threw",
            ),
        ] {
            let path = format!("/{to}/{path}");
            check(path.clone(), dev.get(&path).await, expected);
        }

        // Nobody reads: the source stops.
        let path = format!("/{to}/stream?how=ignore&count=4000");
        check(path.clone(), dev.get(&path).await, "ignored");
        until(&dev, "/state", |state| {
            !state.contains(r#""cancelled":"no""#)
        })
        .await;

        // The target reads after its answer, when the caller has long sent all
        // of it: a body that is closed stays whole.
        let path = format!("/{to}/stream?how=later&count=1");
        check(path.clone(), dev.get(&path).await, "answered");
        let last = format!("/{to}/none?how=last");
        until(&dev, &last, |last| last == "whole 65536").await;
    }
    assert!(wrong.is_empty(), "{wrong:#?}\n{}", dev.log());
}

/// The whole body is 300 MiB, and the target takes some seconds for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_body_is_never_whole_in_memory() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for to in TARGETS {
        assert_eq!(dev.get(&format!("/{to}/stream")).await.1, "got 262144");
    }
    for to in TARGETS {
        let before = dev.memory();
        let path = format!("/{to}/stream?count=4800");
        let call = dev.get(&path);
        tokio::pin!(call);
        let mut most = before;
        let answer = loop {
            celld::asyncrt::select! {
                answer = &mut call => break answer,
                () = tokio::time::sleep(Duration::from_millis(30)) => {
                    most = most.max(dev.memory());
                }
            }
        };
        eprintln!("300 MiB to {to}: node {before} -> {most} MiB");
        assert_eq!(answer, (200, "got 314572800".into()), "{to}");
        assert!(most < before + 150, "{to}: {before} -> {most} MiB");
    }
}
