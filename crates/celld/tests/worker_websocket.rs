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
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    let heard = 0, last = "";
    server.addEventListener("message", (event) => {
      heard++;
      last = event.data;
      if (last === "leave") {
        const codes = [];
        for (const code of [999, 1004, 1005, 1006, 1015, 5000]) {
          try { server.close(code); codes.push(code); } catch (error) { codes.push(error.name); }
        }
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
  constructor(state) { this.state = state; }
  async fetch(request) {
    if (request.method === "POST") await this.state.storage.put("told", await request.text());
    return new Response((await this.state.storage.get("told")) ?? "");
  }
}
"#;

async fn node(root: &Path) -> (Child, String) {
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
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_NODE", "node")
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
          "compatibility_date":"2026-01-01",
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_hears_what_came_before_the_close() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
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

    // The Worker closes with a code of a server; those that no frame carries throw.
    let mut socket = open("left").await;
    socket
        .write_frame(Frame::text(b"leave".to_vec().into()))
        .await
        .unwrap();
    let frame = socket.read_frame().await.unwrap();
    assert_eq!(frame.opcode, OpCode::Close);
    assert_eq!(
        (&frame.payload[..2], &frame.payload[2..]),
        (&1011u16.to_be_bytes()[..], &b"InvalidAccessError"[..])
    );
}
