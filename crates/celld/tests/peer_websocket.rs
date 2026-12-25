// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives two real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::Frame;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

/// The process takes one host runtime, so the tests share it.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

async fn node(root: &Path, name: &str) -> (Child, String) {
    node_with(root, name, &[]).await
}

async fn node_with(root: &Path, name: &str, env: &[(&str, &str)]) -> (Child, String) {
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
        .env("RUST_LOG", "warn")
        .envs(env.iter().copied())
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
    panic!("node {name} exited before listening");
}

async fn deploy(root: &Path, worker: &str) {
    std::fs::write(
        root.join("wrangler.json"),
        r#"{
          "name":"socket", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01",
          "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
          "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
        }"#,
    )
    .unwrap();
    std::fs::write(root.join("index.js"), worker).unwrap();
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

const WORKER: &str = r#"export default {
          fetch(request, env) {
            const room = env.ROOM.get(env.ROOM.idFromName("one"));
            if (!request.url.endsWith("/short")) return room.fetch(request);
            return room.fetch(new Request(request.url, {headers: {Upgrade: "websocket"}}));
          }
        };
        export class Room {
          constructor(state) { this.state = state; this.id = crypto.randomUUID(); }
          fetch(request) {
            const [client, server] = Object.values(new WebSocketPair());
            this.state.acceptWebSocket(server);
            return new Response(null, {status: 101, webSocket: client, headers: {
              "x-room": this.id,
              "x-handshake": ["connection", "sec-websocket-key", "sec-websocket-version"]
                .filter(name => request.headers.has(name)).join(",") || "none"
            }});
          }
          webSocketMessage(ws, message) { ws.send(message); }
        }"#;

/// Says with each word which instance has heard it.
const SLEEPER: &str = r#"
export default {
  fetch: (request, env) => env.ROOM.get(env.ROOM.idFromName("one")).fetch(request),
};
export class Room {
  constructor(state) { this.state = state; this.id = crypto.randomUUID(); }
  async fetch(request) {
    if (request.headers.get("upgrade") !== "websocket")
      return new Response(await this.state.storage.get("closed"));
    const [client, server] = Object.values(new WebSocketPair());
    this.state.acceptWebSocket(server);
    server.serializeAttachment("kept");
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, message) {
    ws.send([message, ws.deserializeAttachment(), this.id].join());
  }
  async webSocketClose(ws, code, reason, clean) {
    await this.state.storage.put("closed", [code, reason, clean].join());
  }
}"#;

#[test]
fn worker_websocket_upgrade_reaches_remote_object() {
    RUNTIME.block_on(upgrade_reaches_remote_object());
}

async fn upgrade_reaches_remote_object() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    deploy(root, WORKER).await;

    tokio::time::timeout(Duration::from_secs(30), async {
        let (_owner, first) = node(root, "owner").await;
        let local = ws_client::connect(&format!("ws://{first}/short"), Default::default())
            .await
            .unwrap_or_else(|error| panic!("local: {error}"));
        assert_eq!(local.headers["x-handshake"], "none");
        let (_peer, second) = node(root, "peer").await;
        for (path, handshake) in [
            ("full", "connection,sec-websocket-key,sec-websocket-version"),
            ("short", "none"),
        ] {
            let mut remote =
                ws_client::connect(&format!("ws://{second}/{path}"), Default::default())
                    .await
                    .unwrap_or_else(|error| panic!("remote {path}: {error}"));
            assert_eq!(remote.headers["x-room"], local.headers["x-room"]);
            assert_eq!(remote.headers["x-handshake"], handshake);
            remote
                .socket
                .write_frame(Frame::text(b"ping".to_vec().into()))
                .await
                .unwrap();
            assert_eq!(&*remote.socket.read_frame().await.unwrap().payload, b"ping");
        }
        // A response alone must not turn an ordinary fetch into an upgrade.
        let refused = reqwest::get(format!("http://{second}/plain"))
            .await
            .unwrap();
        assert_eq!(refused.status(), hyper::StatusCode::INTERNAL_SERVER_ERROR);
    })
    .await
    .expect("two-node WebSocket test timed out");
}

/// The client is on another node than the object, and the object sleeps. A message and a
/// close must wake it, as those of a client on its own node do.
#[test]
fn a_remote_socket_wakes_an_object_that_hibernates() {
    RUNTIME.block_on(remote_socket_wakes_the_object());
}

async fn remote_socket_wakes_the_object() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    deploy(root, SLEEPER).await;
    let env = [("CELLD_IDLE_EVICT_S", "1")];
    let test = async {
        let (_owner, first) = node_with(root, "owner", &env).await;
        let told = async || {
            let reply = reqwest::get(format!("http://{first}/")).await.unwrap();
            reply.text().await.unwrap()
        };
        assert_eq!(told().await, "");
        let (_peer, second) = node_with(root, "peer", &env).await;
        let remote = ws_client::connect(&format!("ws://{second}/"), Default::default()).await;
        let mut socket = remote.unwrap_or_else(|error| panic!("{error}")).socket;
        let mut say = async |word: &str| {
            let frame = Frame::text(word.as_bytes().to_vec().into());
            socket.write_frame(frame).await.unwrap();
            let reply = socket.read_frame().await.unwrap();
            let reply = String::from_utf8(reply.payload.to_vec()).unwrap();
            let (heard, instance) = reply.rsplit_once(',').unwrap();
            assert_eq!(heard, format!("{word},kept"));
            instance.to_owned()
        };
        // Each word finds another instance than the one before, so it woke the object.
        let mut last = say("first").await;
        for word in ["second", "third"] {
            let next = loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let next = say(word).await;
                if next != last {
                    break next;
                }
            };
            last = next;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        socket
            .write_frame(Frame::close(4001, b"enough"))
            .await
            .unwrap();
        while told().await != "4001,enough,true" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(90), test)
        .await
        .expect("the test of a sleeping object timed out");
}
