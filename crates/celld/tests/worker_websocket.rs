// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A Worker that keeps the server end of its client's socket (`accept()`).
//!
//! What the client sent before its close reaches the Worker, and then the
//! close with its code. The connection is over by then: a client that says its
//! last words and closes does not wait for the Worker to read them.

use std::path::Path;
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

/// The Worker counts what it hears and leaves the result in an object: another
/// isolate can answer the question about it.
const WORKER: &str = r#"
const told = (env, name) => env.ROOM.get(env.ROOM.idFromName(name));
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const name = url.searchParams.get("n");
    if (url.pathname === "/heard") return told(env, name).fetch(request);
    if (url.pathname === "/greeted") return told(env, name).fetch(request);
    // An object dials another one, and then its instance ends.
    if (url.pathname === "/dial") return told(env, "dialler").fetch(request);
    if (url.pathname === "/abort")
      return told(env, "dialler").fetch(request).catch((error) => new Response(error.message));
    if (url.pathname === "/talk") {
      // The Worker keeps the client's end of an object's socket.
      const count = Number(url.searchParams.get("count"));
      const answer = await told(env, name).fetch(request.url, { headers: { Upgrade: "websocket" } });
      const socket = answer.webSocket;
      let heard = 0, last = "";
      const ended = new Promise((resolve) => socket.addEventListener("close", resolve));
      socket.addEventListener("message", (event) => { heard++; last = event.data; });
      socket.accept();
      if (count === 0) socket.close(4003, "mine");
      const { code, reason, wasClean } = await ended;
      return Response.json({ heard, last, code, reason, wasClean });
    }
    if (url.pathname === "/echo" || url.pathname === "/left") {
      const answer = await told(env, name).fetch(request.url, { headers: { Upgrade: "websocket" } });
      const socket = answer.webSocket;
      if (url.pathname === "/left") return new Response("nobody accepts it");
      const heard = new Promise((resolve) => socket.addEventListener("message", (event) =>
        resolve(typeof event.data === "string" ? event.data : event.data.byteLength)));
      socket.accept();
      const bytes = Number(url.searchParams.get("bytes"));
      socket.send(bytes ? new Uint8Array(bytes) : "word");
      const said = await heard;
      socket.close(4001, "heard");
      return new Response(said);
    }
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    let heard = 0, last = "";
    server.addEventListener("message", (event) => {
      heard++;
      last = event.data;
      if (last === "throw") throw new Error("stop");
      if (last === "empty") server.close();
      if (last === "leave") {
        const codes = [];
        for (const code of [999, 1004, 1005, 1006, 1015, 5000]) {
          try { server.close(code); codes.push(code); } catch (error) { codes.push(error.name); }
        }
        try { server.close(undefined, "why"); } catch (error) { codes.push(error.message); }
        server.close(1011, [...new Set(codes)].join());
      }
    });
    ctx.waitUntil(new Promise((resolve) => server.addEventListener("close", (event) => {
      const { code, reason, wasClean } = event;
      resolve(told(env, name).fetch("http://room/tell", {
        method: "POST", body: JSON.stringify({ heard, last, code, reason, wasClean }),
      }));
    })));
    return new Response(null, { status: 101, webSocket: client });
  },
};
export class Room {
  constructor(state, env) { this.state = state; this.env = env; }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/greeted") {
      // An object dials a server that speaks first, and accepts late.
      const answer = await fetch("http://" + url.searchParams.get("host"), {
        headers: { Upgrade: "websocket" },
      });
      const socket = answer.webSocket, heard = [];
      await new Promise((resolve) => setTimeout(resolve, 300));
      socket.accept();
      await null;
      socket.addEventListener("message", (event) => heard.push(event.data.slice(0, 5)));
      socket.addEventListener("close", (event) =>
        this.state.storage.put("told", [...heard, event.code].join()));
      // The event ends here, before anything is delivered.
      return new Response();
    }
    if (url.pathname === "/abort") this.state.abort("ended");
    if (url.pathname === "/dial") {
      const answer = await told(this.env, url.searchParams.get("n")).fetch("http://room/", {
        headers: { Upgrade: "websocket" },
      });
      const heard = new Promise((resolve) =>
        answer.webSocket.addEventListener("message", (event) => resolve(event.data)));
      answer.webSocket.accept();
      answer.webSocket.send("word");
      return new Response(await heard);
    }
    if (request.headers.get("upgrade") === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener("message", (event) => server.send(event.data));
      server.addEventListener("close", (event) =>
        this.state.storage.put("told", [event.code, event.reason].join()));
      const count = Number(url.searchParams.get("count"));
      for (let i = 0; i < count; i++) server.send(String(i));
      if (count) server.close(4002, "all");
      return new Response(null, { status: 101, webSocket: client });
    }
    if (request.method === "POST") await this.state.storage.put("told", await request.text());
    return new Response((await this.state.storage.get("told")) ?? "");
  }
}
"#;

async fn node(root: &Path) -> (Child, String) {
    named_node(root, "node", "300").await
}

async fn named_node(root: &Path, name: &str, budget_s: &str) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args([
            "--no-control-plane",
            "--bucket",
            "celld-dev",
            "--listen",
            "127.0.0.1:0",
        ])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join(name))
        .env("CELLD_NODE", name)
        .env("CELLD_HANDLER_BUDGET_S", budget_s)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
    while let Some(line) = lines.next_line().await.unwrap() {
        if let Some(address) = line.strip_prefix("celld listening on ") {
            return (child, address.split_whitespace().next().unwrap().to_owned());
        }
    }
    panic!("the node exited before listening");
}

async fn deploy(root: &Path) {
    std::fs::write(
        root.join("wrangler.json"),
        r#"{
          "name":"socket", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-04-07",
          "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
          "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
        }"#,
    )
    .unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
    let built = deploy::build(&deploy::Options {
        config: Some(root.to_owned()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: deploy::VarOverrides::None,
        local_images: true,
        no_activate: false,
    })
    .unwrap();
    celld::wake_format::ensure_ready(&bucket).await.unwrap();
    deploy::write(&bucket, &built).await.unwrap();
}

/// What the Worker heard on the socket `name`, once it heard its end.
async fn heard(address: &str, name: &str) -> String {
    for _ in 0..100 {
        let url = format!("http://{address}/heard?n={name}");
        let told = reqwest::get(url).await.unwrap().text().await.unwrap();
        if !told.is_empty() {
            return told;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the Worker heard no end of {name}");
}

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(120), test).await })
        .expect("the WebSocket test timed out");
}

#[test]
fn a_worker_hears_what_came_before_the_close() {
    run(before_the_close());
}

async fn before_the_close() {
    let root = tempfile::tempdir().unwrap();
    deploy(root.path()).await;
    let (_node, address) = node(root.path()).await;
    let open = async |name: &str| {
        let url = format!("ws://{address}/?n={name}");
        ws_client::connect(&url, Default::default())
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .socket
    };

    // Few and many, and more than the input queue takes at once (1 MiB).
    for (name, messages, size) in [("few", 10, 8), ("many", 3000, 8), ("large", 60, 60_000)] {
        let mut socket = open(name).await;
        for i in 0..messages {
            let text = format!("{i:0size$}").into_bytes();
            socket.write_frame(Frame::text(text.into())).await.unwrap();
        }
        socket
            .write_frame(Frame::close(4002, b"all"))
            .await
            .unwrap();
        drop(socket);
        let last = format!("{:0size$}", messages - 1);
        let all = serde_json::json!({
            "heard": messages, "last": last, "code": 4002, "reason": "all", "wasClean": true,
        });
        let told: serde_json::Value = serde_json::from_str(&heard(&address, name).await).unwrap();
        assert!(told == all, "{name}: {told:.200}");
    }

    // A client that is gone without a close: its words, then an abnormal end.
    let mut socket = open("gone").await;
    for _ in 0..500 {
        socket
            .write_frame(Frame::text(b"word".to_vec().into()))
            .await
            .unwrap();
    }
    drop(socket);
    let told: serde_json::Value = serde_json::from_str(&heard(&address, "gone").await).unwrap();
    assert_eq!(
        (&told["heard"], &told["code"]),
        (&500.into(), &1006.into()),
        "{told}"
    );

    // Without a code the close frame is empty.
    let mut socket = open("empty").await;
    let empty = Frame::text(b"empty".to_vec().into());
    socket.write_frame(empty).await.unwrap();
    let frame = socket.read_frame().await.unwrap();
    assert_eq!((frame.opcode, frame.payload.len()), (OpCode::Close, 0));

    // The Worker closes with a code of a server; those that no frame carries throw, and
    // so does a reason without a code.
    let mut socket = open("left").await;
    socket
        .write_frame(Frame::text(b"leave".to_vec().into()))
        .await
        .unwrap();
    let frame = socket.read_frame().await.unwrap();
    assert_eq!(frame.opcode, OpCode::Close);
    assert_eq!(
        (&frame.payload[..2], &frame.payload[2..]),
        (
            &1011u16.to_be_bytes()[..],
            &b"InvalidAccessError,If you specify a WebSocket close reason, you must also specify a code."[..]
        )
    );
}

/// The same for the socket of an object on this node, which the host pipes.
#[test]
fn a_worker_hears_what_an_object_said_before_its_close() {
    run(what_an_object_said());
}

async fn what_an_object_said() {
    let root = tempfile::tempdir().unwrap();
    deploy(root.path()).await;
    let (_node, address) = node(root.path()).await;
    hears_the_object(&address, &[10, 3000, 0]).await;
}

/// Two nodes. The first one has the object of each name.
async fn pair(root: &Path, names: &[&str], budget_s: &str) -> [(Child, String); 2] {
    deploy(root).await;
    let owner = named_node(root, "owner", budget_s).await;
    for name in names {
        let url = format!("http://{}/heard?n={name}", owner.1);
        assert_eq!(reqwest::get(url).await.unwrap().status(), 200);
    }
    [owner, named_node(root, "caller", budget_s).await]
}

/// The same for the socket of an object on another node.
#[test]
fn a_worker_accepts_the_socket_of_an_object_on_another_node() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let names = ["talk0", "talk10", "talk200", "echo"];
        let [(_owner, owner), (_caller, caller)] = pair(root.path(), &names, "300").await;
        for (more, said) in [("", "word"), ("&bytes=3000000", "3000000")] {
            let url = format!("http://{caller}/echo?n=echo{more}");
            let reply = reqwest::get(url).await.unwrap().text().await.unwrap();
            assert_eq!(reply, said);
        }
        assert_eq!(heard(&owner, "echo").await, "4001,heard");
        hears_the_object(&caller, &[0, 10, 200]).await;
    });
}

/// A Worker drops the response with the socket. The object on the other node hears the
/// end of it when no handler that got the response can still run.
#[test]
fn a_socket_that_no_worker_accepts_does_not_stay() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let [(_owner, owner), (_caller, caller)] = pair(root.path(), &["left"], "2").await;
        let url = format!("http://{caller}/left?n=left");
        assert_eq!(reqwest::get(url).await.unwrap().status(), 200);
        assert_eq!(heard(&owner, "left").await, "1006,");
    });
}

/// An object that dialled one on another node ends its instance.
#[test]
fn a_socket_to_another_node_ends_with_the_instance_that_opened_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let [(_owner, owner), (_caller, caller)] = pair(root.path(), &["far"], "300").await;
        let get = async |path: &str| {
            let reply = reqwest::get(format!("http://{caller}{path}")).await;
            reply.unwrap().text().await.unwrap()
        };
        assert_eq!(get("/dial?n=far").await, "word");
        assert_eq!(get("/abort").await, "ended");
        assert_eq!(heard(&owner, "far").await, "1006,");
    });
}

async fn hears_the_object(address: &str, counts: &[usize]) {
    let mut failures = Vec::new();
    for &count in counts {
        let url = format!("http://{address}/talk?n=talk{count}&count={count}");
        let told = reqwest::get(url).await.unwrap().text().await.unwrap();
        let (last, code, reason) = match count {
            // The Worker closes, and hears its own close.
            0 => (String::new(), 4003, "mine"),
            _ => ((count - 1).to_string(), 4002, "all"),
        };
        let all = serde_json::json!({
            "heard": count, "last": last, "code": code, "reason": reason, "wasClean": true,
        });
        if serde_json::from_str(&told).ok() != Some(all) {
            failures.push(format!("{count}: {told}"));
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

/// A listener that throws ends its socket, as in workerd. The connection used
/// to stay, with a full queue that nobody reads, until the event ended.
#[test]
fn a_listener_that_throws_ends_its_socket() {
    run(listener_that_throws());
}

async fn listener_that_throws() {
    let root = tempfile::tempdir().unwrap();
    deploy(root.path()).await;
    let (_node, address) = node(root.path()).await;
    // The second client sends more than the queue takes (1 MiB).
    for (name, more) in [("thrown", 0), ("flooded", 60)] {
        let url = format!("ws://{address}/?n={name}");
        let mut socket = ws_client::connect(&url, Default::default())
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .socket;
        let words = std::iter::once(b"throw".to_vec());
        for word in words.chain(std::iter::repeat_n(vec![b'a'; 60_000], more)) {
            // The node can hang up in the middle.
            if socket.write_frame(Frame::text(word.into())).await.is_err() {
                break;
            }
        }
        if more == 0 {
            let frame = socket.read_frame().await.unwrap();
            assert_eq!(frame.opcode, OpCode::Close);
            assert_eq!(frame.payload[..2], 1011u16.to_be_bytes());
        }
        let told: serde_json::Value = serde_json::from_str(&heard(&address, name).await).unwrap();
        let all = serde_json::json!({
            "heard": 1, "last": "throw", "code": 1006, "reason": "Error: stop", "wasClean": false,
        });
        assert_eq!(told, all, "{name}");
    }
}

/// A server that greets its client and leaves at once.
async fn greeter(messages: usize, size: usize) -> std::net::SocketAddr {
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap();
    let service = hyper::service::service_fn(move |mut request| async move {
        let (answer, upgrade) = fastwebsockets::upgrade::upgrade(&mut request).unwrap();
        tokio::spawn(async move {
            let mut socket = upgrade.await.unwrap();
            for i in 0..messages {
                let mut text = i.to_string().into_bytes();
                text.resize(size, b' ');
                if socket.write_frame(Frame::text(text.into())).await.is_err() {
                    return;
                }
            }
            let _ = socket.write_frame(Frame::close(4001, b"all")).await;
            let _ = socket.read_frame().await;
        });
        Ok::<_, std::convert::Infallible>(answer)
    });
    tokio::spawn(async move {
        let (stream, _) = server.accept().await.unwrap();
        let stream = hyper_util::rt::TokioIo::new(stream);
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(stream, service)
            .with_upgrades()
            .await;
    });
    address
}

#[test]
fn an_object_hears_what_a_server_said_before_accept() {
    run(said_before_accept());
}

async fn said_before_accept() {
    let root = tempfile::tempdir().unwrap();
    deploy(root.path()).await;
    let (_node, address) = node(root.path()).await;
    // One message above the budget of the queue (1 MiB) is still taken; what
    // comes behind it is not, and ends the socket.
    let large = 2 * 1024 * 1024;
    for (name, messages, size, all) in [
        ("greeted", 3, 5, "0    ,1    ,2    ,4001"),
        ("large", 1, large, "0    ,4001"),
        ("too-much", 3, large, "0    ,1009"),
    ] {
        let host = greeter(messages, size).await;
        let url = format!("http://{address}/greeted?n={name}&host={host}");
        let status = reqwest::get(url).await.unwrap().status();
        assert_eq!(status, 200, "{name}");
        assert_eq!(heard(&address, name).await, all, "{name}");
    }
}
