// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A closed hibernatable WebSocket leaves the cell's isolate, attachment and
//! all. The harness caches socket objects in `__sockets`, and kept every
//! accepted one until the cell was evicted, so a long-lived cell whose
//! clients came and went filled its heap and then refused new sockets.
//!
//! A socket must leave that cache when the host unregisters it, not when its
//! close handler returns: the host unregisters it only after the handler's
//! frames are flushed, and until then `getWebSockets()` still lists it and
//! caches it again. Here a watcher socket lists every socket, as a broadcast
//! does, while 600 others with a 256 KiB attachment each open, echo and close
//! one at a time. Kept, they would hold about 150 MiB of a 64 MiB heap, so a
//! cell that releases them accepts every one.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode, Payload};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const CONFIG: &str = r#"{
  "name":"release", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
export default {
  fetch(request, env) {
    return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
  },
};
export class Room {
  constructor(state) {
    this.state = state;
  }
  fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    if (new URL(request.url).pathname === "/watch") {
      this.state.acceptWebSocket(server, ["watch"]);
    } else {
      this.state.acceptWebSocket(server);
      server.serializeAttachment({ blob: "a".repeat(256 * 1024) });
      // The attachment is bytes outside the V8 heap. This is as much inside
      // it, so that a socket that stays still fills the heap.
      server.ballast = Array.from({ length: 32 * 1024 }, (_, i) => i + 0.5);
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, message) {
    if (message === "list") {
      // A broadcast: every socket, each with its attachment.
      const sockets = this.state.getWebSockets();
      for (const socket of sockets) socket.deserializeAttachment();
      ws.send(String(sockets.length));
      return;
    }
    ws.send(message);
  }
  async webSocketClose(ws, code) {
    // A durable write holds the close reply behind the output gate, which
    // keeps the socket registered while the watcher lists it.
    await this.state.storage.put("closed", code);
    ws.close(code, "bye");
  }
}
"#;

const SOCKETS: usize = 600;

async fn node(root: &Path) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_NODE", "node")
        .env("CELLD_V8_HEAP_LIMIT_MB", "64")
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
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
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

async fn exchange(connection: &mut ws_client::Connection, text: &[u8]) -> OpCode {
    let message = Frame::text(Payload::Borrowed(text));
    connection.socket.write_frame(message).await.unwrap();
    connection.socket.read_frame().await.unwrap().opcode
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_hibernatable_sockets_leave_the_isolate() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    deploy(root.path()).await;
    let (_node, address) = node(root.path()).await;
    let limit = Duration::from_secs(20);
    let open = |path: &'static str| {
        let url = format!("ws://{address}/{path}");
        async move {
            timeout(limit, ws_client::connect(&url, Default::default()))
                .await
                .expect("the socket opens within 20 seconds")
        }
    };

    let mut watcher = open("watch")
        .await
        .unwrap_or_else(|error| panic!("the watcher opens: {error}"));
    let watch = async {
        loop {
            assert_eq!(exchange(&mut watcher, b"list").await, OpCode::Text);
        }
    };
    let churn = async {
        for socket in 0..SOCKETS {
            let mut connection = open("").await.unwrap_or_else(|error| {
                panic!("socket {socket} was refused: closed sockets hold the heap: {error}")
            });
            timeout(limit, async {
                assert_eq!(exchange(&mut connection, b"ping").await, OpCode::Text);
                let close = Frame::close(1000, b"");
                connection.socket.write_frame(close).await.unwrap();
                let closed = connection.socket.read_frame().await.unwrap();
                assert_eq!(closed.opcode, OpCode::Close, "socket {socket} closes");
            })
            .await
            .unwrap_or_else(|_| panic!("socket {socket} answers within 20 seconds"));
        }
    };
    futures_util::future::select(std::pin::pin!(churn), std::pin::pin!(watch)).await;
}
