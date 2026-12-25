// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A chunk of a stream can be an `ArrayBuffer` or any view, and whoever reads the stream
//! gets exactly its bytes. KV and `HTMLRewriter` take a string too. A chunk that is none of
//! these is an error, and never other bytes with a good answer.

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"chunks", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "services":[{"binding":"SELF","service":"chunks","entrypoint":"Target"}],
  "kv_namespaces":[{"binding":"KV","id":"kv"}],
  "r2_buckets":[{"binding":"R2","bucket_name":"r2"}]
}"#;

const WORKER: &str = r#"
import { WorkerEntrypoint } from "cloudflare:workers";
const bytes = (value) => Array.from(new Uint8Array(value));
const text = (value) => Array.from(new TextEncoder().encode(value));
export class Target extends WorkerEntrypoint {
  async fetch(request) { return new Response(await request.arrayBuffer()); }
  async take(stream) { return bytes(await new Response(stream).arrayBuffer()); }
}

// The same bytes as each kind of chunk.
const KINDS = {
  array: (data) => new Uint8Array(data),
  buffer: (data) => new Uint8Array(data).buffer,
  view: (data) => new DataView(new Uint8Array([9, ...data, 9]).buffer, 1, data.length),
  part: (data) => new Uint8Array(new Uint8Array([9, ...data, 9]).buffer, 1, data.length),
  words: (data) => new Uint16Array(new Uint8Array(data).buffer),
};
const WRONG = {
  text: () => "text", number: () => 7, nothing: () => null, object: () => ({ byteLength: 4 }),
};
const one = (chunk) => new ReadableStream({
  start(controller) { controller.enqueue(chunk); controller.close(); },
});
// One buffer for all chunks. The source fills it again when the next read asks.
const again = (data) => {
  const buffer = new Uint8Array(1);
  let at = 0;
  return new ReadableStream({
    pull(controller) {
      if (at === data.length) return controller.close();
      buffer[0] = data[at++];
      controller.enqueue(buffer);
    },
  }, { highWaterMark: 0 });
};
const through = async (stream, transform) =>
  bytes(await new Response(stream.pipeThrough(transform)).arrayBuffer());
const form = (tail) =>
  text(`--b\r\nContent-Disposition: form-data; name="a"\r\n\r\n${tail}\r\n--b--\r\n`);
const readForm = async (stream) => {
  const headers = { "content-type": "multipart/form-data; boundary=b" };
  return (await new Response(stream, { headers }).formData()).get("a");
};

// Who reads a body whole, or stores it.
const BODIES = {
  text: async (stream) => text(await new Response(stream).text()),
  json: async (stream) => text(JSON.stringify(await new Response(stream).json())),
  arrayBuffer: async (stream) => bytes(await new Response(stream).arrayBuffer()),
  blob: async (stream) => bytes(await (await new Response(stream).blob()).arrayBuffer()),
  request: async (stream) => text(await new Request("http://x/", { method: "POST", body: stream }).text()),
  call: async (stream, env) =>
    bytes(await (await env.SELF.fetch("http://x/", { method: "POST", body: stream })).arrayBuffer()),
  kv: async (stream, env) => {
    const key = crypto.randomUUID();
    await env.KV.put(key, stream);
    return bytes(await env.KV.get(key, "arrayBuffer"));
  },
  r2: async (stream, env) => {
    const key = crypto.randomUUID();
    await env.R2.put(key, stream);
    return bytes(await (await env.R2.get(key)).arrayBuffer());
  },
  rewriter: async (stream) => bytes(await new HTMLRewriter().on("b", {})
    .transform(new Response(stream)).arrayBuffer()),
};
// Who takes a chunk or a value for itself.
const OTHERS = {
  tee: async (stream) => {
    const [a, b] = stream.tee();
    const [x, y] = await Promise.all([new Response(a).text(), new Response(b).text()]);
    return x === y ? text(x) : "the branches differ";
  },
  rpc: (stream, env) => env.SELF.take(stream),
  digest: async (stream) => {
    const digest = new crypto.DigestStream("SHA-256");
    await stream.pipeTo(digest);
    const same = await crypto.subtle.digest("SHA-256", new Uint8Array(DATA));
    return String(bytes(await digest.digest)) === String(bytes(same)) ? DATA : "another digest";
  },
  gzip: (stream) => through(
    stream.pipeThrough(new CompressionStream("gzip")), new DecompressionStream("gzip")),
  decoder: (stream) => through(stream.pipeThrough(new TextDecoderStream()), new TextEncoderStream()),
  identity: (stream) => through(stream, new IdentityTransformStream()),
  fixed: (stream) => through(stream, new FixedLengthStream(DATA.length)),
};
const VALUES = {
  blob: async (value) => bytes(await new Blob([value]).arrayBuffer()),
  response: async (value) => bytes(await new Response(value).arrayBuffer()),
  kv: async (value, env) => {
    const key = crypto.randomUUID();
    await env.KV.put(key, value);
    return bytes(await env.KV.get(key, "arrayBuffer"));
  },
  r2: async (value, env) => {
    const key = crypto.randomUUID();
    await env.R2.put(key, value);
    return bytes(await (await env.R2.get(key)).arrayBuffer());
  },
  socket: (value) => new Promise((resolve) => {
    const [client, server] = Object.values(new WebSocketPair());
    client.binaryType = server.binaryType = "arraybuffer";
    client.accept();
    server.accept();
    client.addEventListener("message", ({ data }) => resolve(bytes(data)));
    server.send(value);
  }),
};
const DATA = text('"h\u00e9l"');

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname.slice(1);
    if (path.startsWith("client/")) return new Response(one(KINDS[path.slice(7)](DATA)));
    if (path !== "all") return new Response("ok");
    const faults = [];
    const checks = [];
    const expect = (name, work, wanted) => checks.push(check(name, work, wanted));
    const check = async (name, work, wanted, after = () => {}) => {
      let timer;
      const late = new Promise((resolve) => {
        timer = setTimeout(resolve, 5000, "no answer in 5 s");
      });
      const got = await Promise.race([
        Promise.resolve().then(work).catch((error) => `${error.name}: ${error.message}`), late,
      ]);
      clearTimeout(timer);
      if (String(got) !== String(wanted)) faults.push(`${name}: ${String(got).slice(0, 200)}`);
      after();
    };
    for (const [kind, chunk] of Object.entries(KINDS)) {
      for (const [name, read] of Object.entries({ ...BODIES, ...OTHERS }))
        expect(`${name} of ${kind}`, () => read(one(chunk(DATA)), env), DATA);
      for (const [name, take] of Object.entries(VALUES))
        expect(`value ${name} of ${kind}`, () => take(chunk(DATA), env), DATA);
      const tail = form("x").length % 2 ? "xy" : "x";
      expect(`form of ${kind}`, () => readForm(one(chunk(form(tail)))), tail);
    }
    for (const [name, read] of Object.entries(BODIES))
      expect(`${name} of one buffer`, () => read(again(DATA), env), DATA);
    // Each chunk for itself, so a half of a surrogate pair is U+FFFD. Measured with
    // workerd 1.20261216.1.
    const strings = {
      text: [["\u043f\u0440\u0438", "\u0432\u0435\u0442"], text("\u043f\u0440\u0438\u0432\u0435\u0442")],
      mixed: [["a", new Uint8Array([98]), "", "\u0436"], text("ab\u0436")],
      pair: [["\ud83d", "\ude00"], text("\ufffd\ufffd")],
      empty: [[""], []],
      large: [["\u0436".repeat(70000), "end"], text("\u0436".repeat(70000) + "end")],
    };
    for (const [kind, [chunks, wanted]] of Object.entries(strings))
      for (const name of ["kv", "rewriter"])
        expect(`${name} of strings: ${kind}`, () => BODIES[name](new ReadableStream({
          start(controller) {
            for (const chunk of chunks) controller.enqueue(chunk);
            controller.close();
          },
        }), env), wanted);
    const refused = "TypeError: This ReadableStream did not return bytes.";
    for (const [kind, chunk] of Object.entries(WRONG)) {
      for (const [name, read] of Object.entries(BODIES)) {
        // These three take it as its UTF-8. For calls see string_chunks.rs.
        if (kind === "text" && ["call", "kv", "rewriter"].includes(name)) continue;
        let cancelled = false;
        const stream = new ReadableStream({
          start(controller) { controller.enqueue(chunk()); },
          cancel() { cancelled = true; },
        });
        checks.push(check(`${name} of ${kind}`, () => read(stream, env), refused, () => {
          if (!cancelled) faults.push(`${name} of ${kind}: not cancelled`);
        }));
      }
    }
    await Promise.all(checks);
    return new Response(faults.sort().join("\n"));
  },
};
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_reader_of_a_stream_gets_the_bytes_of_its_chunks() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for kind in ["array", "buffer", "view", "part", "words"] {
        let answer = dev.get(&format!("/client/{kind}")).await;
        assert_eq!(answer, (200, "\"h\u{e9}l\"".to_owned()), "{kind}");
    }
    let (status, faults) = dev.get("/all").await;
    assert_eq!(status, 200, "{faults}");
    assert!(faults.is_empty(), "{faults}");
}
