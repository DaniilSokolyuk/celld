// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives two real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::Frame;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

async fn node(root: &Path, name: &str) -> (Child, String) {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_websocket_upgrade_reaches_remote_object() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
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
    std::fs::write(
        root.join("index.js"),
        r#"export default {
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
        }"#,
    )
    .unwrap();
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
