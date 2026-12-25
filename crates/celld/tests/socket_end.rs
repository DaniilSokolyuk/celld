// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A WebSocket that an object opened or accepted ends with its instance, unless it
//! hibernates, and the other end hears it. As in workerd, the connection just drops: code 1006, and not clean.

mod support;

use std::time::{Duration, Instant};

use celld::ws_client;
use fastwebsockets::{Frame, OpCode, Payload};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"sockets", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "services":[{"binding":"SELF","service":"sockets","entrypoint":"Peer","props":{"a":1}}],
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room", "Child"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const upgrade = { headers: { Upgrade: "websocket" } };
const told = (from) => (event) =>
  console.log(`[${from}] heard ${event.type} ${event.code} ${event.wasClean} <${event.reason}>`);
// The far end of a socket: it says who it is for, and what it hears.
const peer = (name) => {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  server.addEventListener("message", (event) => console.log(`[${name}] heard ${event.data}`));
  server.addEventListener("close", told(name));
  return new Response(null, { status: 101, webSocket: client });
};
export class Peer extends WorkerEntrypoint {
  fetch(request) { return peer(new URL(request.url).searchParams.get("for")); }
}
class Base extends DurableObject {
  me = crypto.randomUUID();
  async dial(where, name, origin) {
    const path = `/peer?for=${name}`;
    const far = this.env.ROOM.getByName("far-" + name);
    const reply = await (where === "network" ? fetch(origin + "/far-" + name + path, upgrade)
      : where === "worker" ? this.env.SELF.fetch("http://x" + path, upgrade)
      : far.fetch(`http://x/far-${name}/${where === "sleeper" ? "sleeper" : "peer"}?for=${name}`, upgrade));
    this.socket = reply.webSocket;
    this.socket.addEventListener("close", told("own end of " + name));
    this.socket.accept();
    this.socket.send("hello");
    return this.me;
  }
  end(how) {
    const abort = () => this.ctx.abort("ended");
    const block = () => this.ctx.blockConcurrencyWhile(async () => { throw new Error("ended"); });
    switch (how) {
      case "abort": return abort();
      case "timer": setTimeout(abort, 20); return this.me;
      case "block": return block();
      case "late-block": setTimeout(() => block().catch(() => {}), 20); return this.me;
    }
  }
}
export class Child extends Base {
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener("message", () => server.send(this.me));
    return new Response(null, { status: 101, webSocket: client });
  }
}
export class Room extends Base {
  async fetch(request) {
    const url = new URL(request.url);
    const [, name, action, a, b] = url.pathname.split("/");
    const child = () => this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
    switch (action) {
      case "me": return new Response(this.me);
      // The socket is still on its way when the instance ends.
      case "opening":
        fetch(`${url.origin}/far-${name}/slow?for=${name}`, upgrade).then((reply) => reply.webSocket.accept());
        new WebSocket(`${url.origin.replace("http", "ws")}/far-${name}/slow?for=${name}`);
        await wait(30_000);
        return new Response("not ended");
      case "slow":
        console.log(`[${url.searchParams.get("for")}] is asked`);
        while (!this.mayAnswer) await wait(20);
        return peer(url.searchParams.get("for"));
      case "answer": this.mayAnswer = true; return new Response("ok");
      case "dial": return new Response(await this.dial(a, name, url.origin));
      case "end": return new Response(await this.end(a));
      case "child-dial": return new Response(await child().dial(a, name, url.origin));
      case "child-end": return new Response(await child().end(a));
      case "child-accept": return child().fetch(request);
      case "accept": {
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        server.addEventListener("message", () => server.send(this.me));
        server.addEventListener("close", told("accepting " + name));
        // The instance can end before the client has its 101.
        if (a === "ending") setTimeout(() => this.ctx.abort("ended"), 0);
        return new Response(null, { status: 101, webSocket: client });
      }
      case "peer": return peer(url.searchParams.get("for"));
      case "sleeper":
      case "hibernate": {
        const [client, server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server);
        server.serializeAttachment(url.searchParams.get("for") ?? name);
        return new Response(null, { status: 101, webSocket: client });
      }
    }
  }
  webSocketMessage(socket, message) {
    console.log(`[${socket.deserializeAttachment()}] heard ${message}`);
    socket.send(this.me);
  }
  webSocketClose(socket, code, reason, wasClean) {
    told(socket.deserializeAttachment())({ type: "close", code, reason, wasClean });
  }
}
export default {
  async fetch(request, env) {
    const [, name] = new URL(request.url).pathname.split("/");
    if (!name) return new Response("ok");
    try { return await env.ROOM.getByName(name).fetch(request); }
    catch (error) { return new Response(error.message, { status: 500 }); }
  },
};
"#;

async fn logged(dev: &Dev, text: &str) -> bool {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(5) {
        if dev.log().contains(text) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

async fn open(dev: &Dev, path: &str) -> ws_client::Connection {
    let url = format!("ws://127.0.0.1:{}{path}", dev.port);
    let opened = ws_client::connect(&url, Default::default()).await;
    opened.unwrap_or_else(|error| panic!("{path}: {error}"))
}

/// Send a word and give the answer, or how the connection ended.
async fn say(client: &mut ws_client::Connection) -> Result<String, String> {
    let word = Frame::text(Payload::Borrowed(b"word"));
    let sent = client.socket.write_frame(word).await;
    sent.map_err(|error| error.to_string())?;
    hear(client).await
}

/// The next text, or how the connection ended.
async fn hear(client: &mut ws_client::Connection) -> Result<String, String> {
    let frame = tokio::time::timeout(Duration::from_secs(5), client.socket.read_frame()).await;
    let frame = frame.map_err(|_| "silence".to_string())?;
    let frame = frame.map_err(|error| format!("dropped: {error}"))?;
    let text = String::from_utf8_lossy(&frame.payload).into_owned();
    match frame.opcode {
        OpCode::Text => Ok(text),
        opcode => Err(format!("{opcode:?} {:?} {text}", &frame.payload[..2])),
    }
}

/// Dial from one object, end its instance, and say what is wrong.
async fn check(dev: &Dev, of: &str, wher: &str, how: &str) -> Option<String> {
    let name = format!("{of}{wher}-{how}");
    let first = dev.get(&format!("/{name}/{of}dial/{wher}")).await;
    let greeted = logged(dev, &format!("[{name}] heard hello")).await;
    let before = dev.log().contains(&format!("[{name}] heard close"));
    // The root of a facet ends the facet too.
    let ender = if how == "root" {
        "end/abort".into()
    } else {
        format!("{of}end/{how}")
    };
    dev.get(&format!("/{name}/{ender}")).await;
    let ended = logged(dev, &format!("[{name}] heard close 1006 false")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let next = dev.get(&format!("/{name}/me")).await;
    let log = dev.log();
    let own = log.contains(&format!("[own end of {name}] heard"));
    let heard: Vec<_> = log
        .lines()
        .filter_map(|line| line.split_once(&format!("[{name}] heard close")))
        .map(|(_, rest)| rest.to_owned())
        .collect();
    let right = first.0 == 200 && greeted && !before && ended && !own && heard.len() == 1;
    (!right || next.0 != 200)
        .then(|| format!("{name}: {first:?}, greeted {greeted}, closed before {before}, far end heard {heard:?}, own end heard {own}, next {next:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_that_an_object_opened_ends_with_its_instance() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let mut wrong = Vec::new();
    for wher in ["network", "object", "sleeper", "worker"] {
        let mut checks = Vec::new();
        for how in ["abort", "timer", "block", "late-block"] {
            checks.push(check(&dev, "", wher, how));
        }
        for how in ["abort", "timer", "root"] {
            checks.push(check(&dev, "child-", wher, how));
        }
        wrong.extend(
            futures_util::future::join_all(checks)
                .await
                .into_iter()
                .flatten(),
        );
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The connection that comes after the end has no owner, and drops at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_that_opens_after_the_end_of_its_instance_ends_too() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let twice = async |text: &str| {
        let started = Instant::now();
        while dev.log().matches(text).count() < 2 {
            assert!(started.elapsed() < Duration::from_secs(8), "{}", dev.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let end = async {
        twice("[a] is asked").await;
        dev.get("/a/end/abort").await
    };
    let (opening, end) = tokio::join!(dev.get("/a/opening"), end);
    assert_eq!((opening.0, end.0), (500, 500));
    let me = dev.get("/a/me").await;
    assert_eq!(dev.get("/far-a/answer").await.0, 200);
    twice("[a] heard close 1006 false").await;
    assert_eq!(dev.get("/a/me").await, me);
}

async fn reload(dev: &Dev) {
    let log = dev.log();
    let internal = log.split_once("internal listening on ").unwrap().1;
    let internal = internal.split_whitespace().next().unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let reload = client.post(format!("http://{internal}/reload")).send();
    assert!(reload.await.unwrap().status().is_success());
}

/// A deployment gives the object another instance as well. The far end of a socket over
/// the network is left out: here it would be an object that the deployment moves too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_that_an_object_opened_ends_at_a_deployment() {
    let env = [("CELLD_DEPLOY_MAX_AGE_S", "1")];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    let kinds = ["object", "sleeper", "worker"];
    for kind in kinds {
        let (status, me) = dev.get(&format!("/{kind}/dial/{kind}")).await;
        assert_eq!(status, 200, "{me}");
        assert!(logged(&dev, &format!("[{kind}] heard hello")).await);
    }
    reload(&dev).await;
    for kind in kinds {
        assert!(
            logged(&dev, &format!("[{kind}] heard close 1006 false")).await,
            "{kind}\n{}",
            dev.log()
        );
    }
}

/// A client that hibernates belongs to the object and not to the instance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sockets_of_the_clients_stay_as_they_were() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for how in ["abort", "timer", "block", "late-block"] {
        let mut sleeper = open(&dev, &format!("/{how}/hibernate")).await;
        let first = say(&mut sleeper).await.unwrap();
        dev.get(&format!("/{how}/end/{how}")).await;
        let started = Instant::now();
        let mut next = dev.get(&format!("/{how}/me")).await;
        while next.0 != 200 || next.1 == first {
            assert!(
                started.elapsed() < Duration::from_secs(8),
                "{how}: {next:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
            next = dev.get(&format!("/{how}/me")).await;
        }
        let next = next.1;
        assert_eq!(say(&mut sleeper).await, Ok(next), "{how}");
    }
}

/// A client whose socket cannot hibernate has nobody any more, and neither the old instance
/// nor the next one answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_client_is_dropped_with_the_instance() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let mut clients = Vec::new();
    for of in ["", "child-"] {
        for how in ["abort", "timer", "block", "late-block"] {
            let name = format!("{of}{how}");
            let mut client = open(&dev, &format!("/{name}/{of}accept")).await;
            say(&mut client).await.unwrap();
            dev.get(&format!("/{name}/{of}end/{how}")).await;
            let end = hear(&mut client).await.unwrap_err();
            assert!(!end.contains("Close") && end != "silence", "{name}: {end}");
            // The next instance has a client of its own.
            let me = dev.get(&format!("/{name}/me")).await;
            assert_eq!(me.0, 200, "{name}");
            let mut next = open(&dev, &format!("/{name}/{of}accept")).await;
            say(&mut next).await.unwrap();
            clients.push(next);
        }
    }
    assert!(!dev.log().contains("[accepting "), "{}", dev.log());
    for client in &mut clients {
        say(client).await.unwrap();
    }
    for _ in 0..10 {
        let url = format!("ws://127.0.0.1:{}/a/accept/ending", dev.port);
        if let Ok(mut client) = ws_client::connect(&url, Default::default()).await {
            let end = hear(&mut client).await.unwrap_err();
            assert!(end != "silence", "{end}");
        }
    }
    assert_eq!(dev.get("/a/me").await.0, 200);
}

/// A deployment tells such a client why. The one that hibernates stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deployment_closes_an_accepted_client_with_1012() {
    let env = [("CELLD_DEPLOY_MAX_AGE_S", "1")];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    let mut accepted = open(&dev, "/a/accept").await;
    let mut sleeper = open(&dev, "/a/hibernate").await;
    let first = say(&mut accepted).await.unwrap();
    assert_eq!(say(&mut sleeper).await.as_ref(), Ok(&first));
    reload(&dev).await;
    let frame = tokio::time::timeout(Duration::from_secs(10), accepted.socket.read_frame());
    let frame = frame.await.expect("the client hears nothing").unwrap();
    assert_eq!(frame.opcode, OpCode::Close);
    assert_eq!(frame.payload[..2], 1012_u16.to_be_bytes());
    assert_eq!(&frame.payload[2..], b"service restart");
    let next = say(&mut sleeper).await.unwrap();
    assert_ne!(next, first);
}
