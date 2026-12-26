// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A body is read once, as in workerd: `Body::text()` and the others in `api/http.c++`,
//! `kBodyUsedError` in `api/js-readable-stream.c++`, and its test
//! `response-used-body-test.js`. The words are workerd's too, because people search for
//! them.

use serde_json::{json, Value};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"once", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "kv_namespaces":[{"binding":"KV","id":"values"}],
  "r2_buckets":[{"binding":"FILES","bucket_name":"files"}],
  "services":[{"binding":"SELF","service":"once"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
  async fetch(request) { return new Response("room " + await request.text()); }
}
const READS = ["text", "json", "arrayBuffer", "bytes", "blob", "formData"];
const stream = (text) => new ReadableStream({
  start(controller) { controller.enqueue(new TextEncoder().encode(text)); controller.close(); },
});
const form = { "content-type": "application/x-www-form-urlencoded" };
const MAKE = {
  "a Response of text": () => new Response("1", { headers: form }),
  "a Response of a stream": () => new Response(stream("1"), { headers: form }),
  "a Request of text": () => new Request("http://a/", { method: "POST", body: "1", headers: form }),
  "a Request of a stream": () =>
    new Request("http://a/", { method: "POST", body: stream("1"), headers: form }),
};
const said = async (work) => {
  try { return await work() ?? "no error"; } catch (error) { return `${error.name}: ${error.message}`; }
};
export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    const out = {};
    switch (pathname) {
      case "/reads":
        for (const [what, make] of Object.entries(MAKE)) for (const first of READS) {
          const body = make();
          const before = body.bodyUsed;
          await body[first]();
          const again = new Set();
          for (const second of READS) again.add(await said(async () => { await body[second](); }));
          out[`${what}, ${first}()`] = [before, body.bodyUsed, ...again];
        }
        return Response.json(out);
      case "/locked":
        for (const [what, make] of Object.entries(MAKE)) {
          const body = make();
          const reader = body.body.getReader();
          const locked = [body.bodyUsed, await said(async () => { await body.text(); })];
          await reader.read();
          const read = [body.bodyUsed, await said(async () => { await body.text(); })];
          reader.releaseLock();
          out[what] = [...locked, ...read, await said(async () => { await body.text(); })];
        }
        return Response.json(out);
      case "/given": {
        const { KV, FILES, ROOM, SELF } = env;
        const room = () => ROOM.get(ROOM.idFromName("a"));
        const to = {
          "new Response(body)": async (r) => { await new Response(r.body).text(); },
          "new Request(request)": async (r) => { new Request(r); },
          "fetch()": async (r) => { await room().fetch(r); },
          "a service": async (r) => { await SELF.fetch("http://a/echo", { method: "POST", body: r.body }); },
          "KV": async (r) => { await KV.put("k", r.body); },
          "R2": async (r) => { await FILES.put("k", new Response(await new Response(r.body).text()).body); },
        };
        for (const [what, give] of Object.entries(to)) for (const kind of ["text", "a stream"]) {
          const body = MAKE[`a Request of ${kind}`]();
          const given = await said(async () => { await give(body); });
          out[`${what} of ${kind}`] = [given, body.bodyUsed, await said(async () => { await body.text(); })];
        }
        const cached = new Response("1");
        await caches.default.put("http://a/", cached);
        out.cache = [cached.bodyUsed, await said(async () => { await cached.text(); })];
        return Response.json(out);
      }
      case "/used": {
        const used = async (what) => { const body = MAKE[what](); await body.text(); return body; };
        const response = await used("a Response of text");
        const request = await used("a Request of a stream");
        out["new Request()"] = await said(() => { new Request(request); });
        out["with another body"] = await said(async () => new Request(request, { body: "2" }).text());
        out["fetch()"] = await said(async () => { await env.ROOM.get(env.ROOM.idFromName("a")).fetch(request); });
        out["new Response()"] = await said(() => { new Response(response.body); });
        out["clone()"] = await said(() => { response.clone(); });
        const locked = stream("1");
        locked.getReader();
        out.locked = await said(() => { new Response(locked); });
        await env.FILES.put("r2", "1");
        const object = await env.FILES.get("r2");
        const read = [object.bodyUsed, await object.text(), object.bodyUsed];
        out.R2 = [...read, await said(() => object.text()), await said(async () => { await object.arrayBuffer(); })];
        return Response.json(out);
      }
      case "/allowed": {
        const nothing = new Response(null);
        const get = new Request("http://a/");
        const post = new Request("http://a/", { method: "POST" });
        for (const [what, body] of Object.entries({ nothing, get, post }))
          out[what] = [await body.text(), await body.text(), body.bodyUsed];
        const one = new Response(stream("1")), two = one.clone();
        out.clone = [await one.text(), await two.text()];
        const half = new Response("1").body.tee();
        out.tee = [await new Response(half[0]).text(), await new Response(half[1]).text()];
        const first = MAKE["a Request of text"](), copy = first.clone();
        out.request = [await copy.text(), first.bodyUsed, await new Request(first).text()];
        out.incoming = [await request.text(), await request.text()];
        const answer = await env.SELF.fetch("http://a/echo", { method: "POST", body: "2" });
        const answered = answer.clone();
        out.binding = [await answer.text(), await answered.text()];
        return Response.json(out);
      }
      case "/echo": return new Response(await request.text());
      case "/twice": return new Response(await request.text() + await request.text());
      case "/answer": {
        const response = new Response("1");
        await response.text();
        return response;
      }
    }
  },
};
"#;

const USED: &str = "TypeError: Body has already been used. It can only be used once. \
                    Use tee() first if you need to read it twice.";
const LOCKED: &str = "TypeError: This ReadableStream is currently locked to a reader.";

async fn asked(dev: &Dev, path: &str) -> Value {
    let reply = reqwest::get(format!("{}{}", dev.url, path)).await.unwrap();
    let text = reply.text().await.unwrap();
    serde_json::from_str(&text).unwrap_or_else(|_| panic!("{path}: {text}"))
}

async fn started() -> Dev {
    Dev::start(CONFIG, WORKER, &[]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_way_reads_a_body_twice() {
    let dev = started().await;
    let reads = asked(&dev, "/reads").await;
    let reads = reads.as_object().unwrap();
    assert_eq!(reads.len(), 24);
    for (what, found) in reads {
        assert_eq!(found, &json!([false, true, USED]), "{what}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_of_the_stream_uses_the_body() {
    let dev = started().await;
    for (what, found) in asked(&dev, "/locked").await.as_object().unwrap() {
        assert_eq!(found, &json!([false, LOCKED, true, USED, USED]), "{what}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_was_given_away_is_used() {
    let dev = started().await;
    let given = asked(&dev, "/given").await;
    let given = given.as_object().unwrap();
    assert_eq!(given.len(), 13);
    for (what, found) in given {
        let expected = match what.as_str() {
            "cache" => json!([true, USED]),
            _ => json!(["no error", true, USED]),
        };
        assert_eq!(found, &expected, "{what}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_used_body_goes_nowhere() {
    let dev = started().await;
    let request = "TypeError: Cannot reconstruct a Request with a used body.";
    let expected = json!({
        "new Request()": request,
        "with another body": "2",
        "fetch()": request,
        "new Response()": "TypeError: This ReadableStream is disturbed (has already been read \
                           from), and cannot be used as a body.",
        "clone()": "TypeError: This ReadableStream is currently locked to a reader,",
        "locked": "TypeError: This ReadableStream is locked to a reader, and cannot be used as \
                   a body.",
        "R2": [false, "1", true, USED, USED],
    });
    assert_eq!(asked(&dev, "/used").await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_can_be_read_again() {
    let dev = started().await;
    let expected = json!({
        "nothing": ["", "", false], "get": ["", "", false], "post": ["", "", false],
        "clone": ["1", "1"], "tee": ["1", "1"], "request": ["1", false, "1"],
        "incoming": ["", ""], "binding": ["2", "2"],
    });
    assert_eq!(asked(&dev, "/allowed").await, expected);
}

/// The one who made the mistake finds it: the answer has the words, and the place as for
/// each error that nobody catches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_error_says_where_it_was() {
    let dev = started().await;
    let used = USED.strip_prefix("TypeError: ").unwrap();
    let twice = reqwest::Client::new().post(format!("{}/twice", dev.url));
    let twice = twice.body("1").send().await.unwrap();
    assert_eq!(twice.status(), 500);
    let text = twice.text().await.unwrap();
    assert!(
        text.contains(used) && text.contains("[at fetch (worker.js:"),
        "{text}"
    );
    // A used Response as the answer was thrown nowhere.
    let (status, text) = dev.get("/answer").await;
    assert!(status == 500 && text.contains(used), "{status} {text}");
}
