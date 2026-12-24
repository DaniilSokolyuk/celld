// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A socket that a Worker in another isolate made reaches the one that called
//! it: from a loaded Worker (denoland/celld#305) and from a service binding.
//! The caller hands it to its client or keeps it.

use std::time::Duration;

use celld::ws_client::{self, Connection};
use fastwebsockets::{Frame, OpCode, Payload};
use tokio::time::timeout;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"joined", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "services":[{"binding":"ECHO","service":"joined","entrypoint":"Echo","props":{"a":1}}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const ECHO = `
  const echo = (name) => {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.send("hello from " + name);
    server.addEventListener("message", ({ data }) => {
      if (data === "close") return server.close(4001, "by " + name);
      if (data === "closes") return server.send(String(globalThis.closes ?? "none"));
      server.send(name + ":" + data);
    });
    server.addEventListener("close", ({ code, reason }) => {
      globalThis.closes = code + " " + reason;
    });
    return new Response(null, { status: 101, webSocket: client });
  };`;
const echo = (name) => {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  server.addEventListener("message", ({ data }) => server.send(name + ":" + data));
  return new Response(null, { status: 101, webSocket: client });
};

export class Echo extends WorkerEntrypoint {
  fetch() { return echo("service"); }
}
export class Gate extends WorkerEntrypoint {
  fetch(request) { return this.env.ROOM.getByName("a").fetch(request); }
}
export class Room extends DurableObject {
  fetch(request) {
    // The object passes on the socket of a Worker that it loaded.
    if (new URL(request.url).pathname === "/object-loaded")
      return loaded(this.env, this.ctx).fetch(request);
    return echo("object");
  }
}

const loaded = (env, ctx) => env.LOADER.get("echo", () => ({
  compatibilityDate: "2026-01-01", mainModule: "m.js",
  modules: { "m.js": ECHO + `export default { fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/last-close") return new Response(globalThis.closes ?? "none");
    return pathname === "/loaded-object" ? env.GATE.fetch(request) : echo("loaded");
  } };` },
  env: ctx.exports?.Gate ? { GATE: ctx.exports.Gate() } : {},
})).getEntrypoint();

export default {
  async fetch(request, env, ctx) {
    switch (new URL(request.url).pathname) {
      case "/loaded":
      case "/loaded-object":
      case "/last-close":
        return loaded(env, ctx).fetch(request);
      case "/object-loaded":
        return env.ROOM.getByName("a").fetch(request);
      case "/service":
        return env.ECHO.fetch(request);
      // The caller keeps the socket, and talks to its client over another.
      case "/kept": {
        const { webSocket: far } = await loaded(env, ctx).fetch(request);
        const [client, server] = Object.values(new WebSocketPair());
        far.addEventListener("message", ({ data }) => server.send("kept " + data));
        far.addEventListener("close", ({ code, reason }) => server.close(code, reason));
        server.addEventListener("message", ({ data }) =>
          data === "leave" ? far.close(4002, "by the caller") : far.send(data));
        server.accept();
        far.accept();
        // A socket that a Worker keeps closes with its event.
        ctx.waitUntil(new Promise((resolve) => far.addEventListener("close", resolve)));
        return new Response(null, { status: 101, webSocket: client });
      }
      // Nobody takes it.
      case "/dropped":
        return new Response(String((await loaded(env, ctx).fetch(request)).status));
    }
  },
};
"#;

const LIMIT: Duration = Duration::from_secs(20);

async fn open(dev: &Dev, path: &str) -> Connection {
    let url = format!("{}/{path}", dev.url.replace("http", "ws"));
    timeout(LIMIT, ws_client::connect(&url, Default::default()))
        .await
        .expect("the socket opens within 20 seconds")
        .unwrap_or_else(|error| panic!("{path} opens: {error}\n{}", dev.log()))
}

async fn say(connection: &mut Connection, text: &str) {
    let message = Frame::text(Payload::Borrowed(text.as_bytes()));
    connection.socket.write_frame(message).await.unwrap();
}

/// A message, or the code and the reason of the close.
async fn hear(connection: &mut Connection) -> String {
    let frame = timeout(LIMIT, connection.socket.read_frame())
        .await
        .expect("a frame within 20 seconds")
        .unwrap();
    let payload = frame.payload.to_vec();
    if frame.opcode != OpCode::Close {
        return String::from_utf8(payload).unwrap();
    }
    let code = u16::from_be_bytes([payload[0], payload[1]]);
    format!("{code} {}", String::from_utf8_lossy(&payload[2..]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_of_another_isolate_reaches_its_caller() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for (path, hello, name) in [
        ("loaded", Some("hello from loaded"), "loaded"),
        ("loaded-object", None, "object"),
        ("object-loaded", Some("hello from loaded"), "loaded"),
        ("service", None, "service"),
        ("kept", Some("kept hello from loaded"), "kept loaded"),
    ] {
        let mut socket = open(&dev, path).await;
        if let Some(hello) = hello {
            assert_eq!(hear(&mut socket).await, hello, "{path}");
        }
        for text in ["one", "two"] {
            say(&mut socket, text).await;
            let heard = hear(&mut socket).await;
            assert_eq!(heard, format!("{name}:{text}"), "{path}\n{}", dev.log());
            // The call that made the socket has long ended by the second one.
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    // A close goes through from either end, with its code.
    for path in ["loaded", "kept"] {
        let mut socket = open(&dev, path).await;
        hear(&mut socket).await;
        say(&mut socket, "close").await;
        assert_eq!(hear(&mut socket).await, "4001 by loaded", "{path}");
    }
    let mut socket = open(&dev, "kept").await;
    hear(&mut socket).await;
    say(&mut socket, "leave").await;
    assert_eq!(hear(&mut socket).await, "4002 by the caller");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let last = dev.get("/last-close").await;
    assert_eq!(last, (200, "4002 by the caller".into()));

    // A socket that the caller lets go does not stay open.
    let upgrade = reqwest::Client::builder().no_proxy().build().unwrap();
    let answer = upgrade
        .get(format!("{}/dropped", dev.url))
        .send()
        .await
        .unwrap();
    assert_eq!(answer.text().await.unwrap(), "101");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (_, last) = dev.get("/last-close").await;
    assert!(last.starts_with("1006"), "{last}\n{}", dev.log());
}
