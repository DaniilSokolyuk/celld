// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! SIGTERM while an admitted request still needs a WebSocket.
//!
//! The request must end within its own limit, and the node must then hand its
//! cell to the peer.

use std::convert::Infallible;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

/// The stop takes longer than this only if it waits for the no-progress
/// interval (25 seconds) instead of the opening handshake (10 seconds).
const STOP_LIMIT: Duration = Duration::from_secs(20);

const CONFIG: &str = r#"{
  "name":"shutdown", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
const echo = (ws) => new Promise((resolve, reject) => {
  ws.addEventListener("message", (event) => resolve(event.data));
  ws.addEventListener("close", (event) => reject(new Error(`closed: ${event.code}`)));
  ws.addEventListener("error", (event) => reject(new Error(event.message)));
  ws.send("ping");
});

const open = (at) => new Promise((resolve, reject) => {
  const ws = new WebSocket(`ws://${at}/`);
  ws.addEventListener("open", () => resolve(ws));
  ws.addEventListener("error", (event) => reject(new Error(event.message)));
});

const run = async (request) => {
  const at = new URL(request.url).searchParams.get("at");
  try {
    const replies = [await echo(await open(at))];
    // The node is already stopping when the request asks for this one.
    const response = await fetch(`http://${at}/`, { headers: { Upgrade: "websocket" } });
    response.webSocket.accept();
    replies.push(await echo(response.webSocket));
    return new Response(replies.join());
  } catch (error) {
    return new Response(error.message, { status: 502 });
  }
};

// Its application answers a close itself. This one does so only when it is asked to.
const half = (request) => {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept({ allowHalfOpen: true });
  server.addEventListener("close", () => {
    if (!request.url.endsWith("?answers")) return;
    server.send("after");
    server.close(4010, "mine");
  });
  return new Response(null, { status: 101, webSocket: client });
};

export default {
  fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/half-worker") return half(request);
    if (pathname === "/worker") return run(request);
    if (pathname === "/keep") {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener("message", (event) => server.send(event.data));
      return new Response(null, { status: 101, webSocket: client });
    }
    return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request);
  },
};

export class Room {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/object") return run(request);
    if (pathname === "/half-object") return half(request);
    if (pathname === "/closed") return new Response(await this.state.storage.get("closed"));
    if (pathname === "/accept") {
      const at = new URL(request.url).searchParams.get("at");
      if (at) await open(at);
      const [client, server] = Object.values(new WebSocketPair());
      this.state.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    if (pathname === "/put") await this.state.storage.put("value", "kept");
    return new Response(await this.state.storage.get("value"));
  }
  webSocketMessage(ws, message) {
    if (message !== "flood") return ws.send(message);
    for (let i = 0; i < 40; i++) ws.send(new Uint8Array(300_000).fill(i));
  }
  webSocketClose(ws, code, reason, wasClean) {
    return this.state.storage.put("closed", [code, reason, wasClean].join());
  }
}
"#;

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

struct Node {
    child: Child,
    address: String,
    log: Arc<Mutex<String>>,
    captures: [JoinHandle<()>; 2],
}

fn capture(
    output: impl AsyncRead + Send + Unpin + 'static,
    log: Arc<Mutex<String>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut log = log.lock().unwrap();
            log.push_str(&line);
            log.push('\n');
        }
    })
}

impl Node {
    async fn start(root: &Path, name: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        let captures = [
            capture(child.stdout.take().unwrap(), log.clone()),
            capture(child.stderr.take().unwrap(), log.clone()),
        ];
        let address = loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            if let Some(line) = log
                .lines()
                .find_map(|line| line.strip_prefix("celld listening on "))
            {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let node = Self {
            child,
            address,
            log,
            captures,
        };
        node.wait_for_health(200).await;
        node
    }

    async fn get(&self, path: &str) -> Reply {
        get(format!("http://{}{path}", self.address)).await
    }

    async fn wait_for_health(&self, status: u16) {
        while self.get("/.well-known/celld/health").await.unwrap().0 != status {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Send SIGTERM, and return after the node starts to drain. It can be gone by then.
    async fn terminate(&self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        while let Ok((status, _)) = self.get("/.well-known/celld/health").await {
            if status == 503 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Wait for the exit, and return the complete log.
    async fn exit(mut self) -> String {
        let status = self.child.wait().await.unwrap();
        for capture in self.captures {
            capture.await.unwrap();
        }
        let log = self.log.lock().unwrap().clone();
        assert!(status.success(), "{status}\n{log}");
        log
    }
}

type Reply = reqwest::Result<(u16, String)>;

async fn get(url: String) -> Reply {
    // Without them a client asks macOS for its certificates, which can take a second.
    let client = reqwest::Client::builder().tls_built_in_root_certs(false);
    let client = client.no_proxy().build()?;
    let response = client.get(url).send().await?;
    Ok((response.status().as_u16(), response.text().await?))
}

/// A WebSocket server that answers a connection only after `release`.
struct EchoServer {
    address: String,
    accepted: mpsc::UnboundedReceiver<()>,
    release: watch::Sender<bool>,
}

impl EchoServer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (connected, accepted) = mpsc::unbounded_channel();
        let (release, released) = watch::channel(false);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let _ = connected.send(());
                let mut released = released.clone();
                tokio::spawn(async move {
                    if released.wait_for(|released| *released).await.is_ok() {
                        echo(stream).await;
                    }
                });
            }
        });
        Self {
            address,
            accepted,
            release,
        }
    }
}

async fn echo(stream: TcpStream) {
    let service = service_fn(|mut request| async move {
        let (response, socket) = fastwebsockets::upgrade::upgrade(&mut request).unwrap();
        tokio::spawn(async move {
            let mut socket = socket.await.unwrap();
            while let Ok(frame) = socket.read_frame().await {
                if frame.opcode == OpCode::Close {
                    break;
                }
                let reply = Frame::new(true, frame.opcode, None, frame.payload);
                if socket.write_frame(reply).await.is_err() {
                    break;
                }
            }
        });
        Ok::<_, Infallible>(response)
    });
    let _ = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
}

/// An owner of one cell, and the peer that can take it.
async fn nodes(root: &Path) -> (Node, Node) {
    deploy(root).await;
    let owner = Node::start(root, "owner").await;
    assert_eq!(owner.get("/put").await.unwrap(), (200, "kept".into()));
    (owner, Node::start(root, "peer").await)
}

/// Stop the owner while the code at `path` opens a socket. The server answers
/// after the drain starts, or never.
async fn stop_during_open(path: &str, answers: bool) {
    let root = tempfile::tempdir().unwrap();
    let (owner, peer) = nodes(root.path()).await;
    let mut server = EchoServer::start().await;
    let request = tokio::spawn(get(format!(
        "http://{}{path}?at={}",
        owner.address, server.address
    )));
    server.accepted.recv().await.unwrap();

    let started = Instant::now();
    owner.terminate().await;
    if answers {
        server.release.send(true).unwrap();
    }
    let reply = request.await.unwrap();
    let log = owner.exit().await;
    let stopped = started.elapsed();
    celld::note!("{path}, server answers: {answers}: {reply:?}, stopped after {stopped:?}");

    assert!(stopped < STOP_LIMIT, "{stopped:?}\n{log}");
    let (status, body) = reply.unwrap();
    if answers {
        assert_eq!((status, body.as_str()), (200, "ping,ping"), "{log}");
    } else {
        assert_eq!(status, 502, "{body}\n{log}");
        assert!(body.contains("handshake timed out"), "{body}");
    }
    assert!(log.contains("event=\"cell_handoff_accepted\""), "{log}");
    assert_eq!(peer.get("/get").await.unwrap(), (200, "kept".into()));
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(90), test).await })
        .expect("shutdown test timed out");
}

#[test]
fn worker_socket_opens_during_shutdown() {
    run(stop_during_open("/worker", true));
}

#[test]
fn object_socket_opens_during_shutdown() {
    run(stop_during_open("/object", true));
}

#[test]
fn silent_server_fails_the_worker_request_during_shutdown() {
    run(stop_during_open("/worker", false));
}

#[test]
fn silent_server_fails_the_object_request_during_shutdown() {
    run(stop_during_open("/object", false));
}

struct AcceptedSocket {
    client: ws_client::Connection,
    held: JoinHandle<reqwest::Result<(u16, String)>>,
    owner: Node,
    /// A server that is dropped closes its connections, and `held` would end.
    _silent: EchoServer,
    _peer: Node,
    _root: tempfile::TempDir,
}

/// The owner stops while a client opens a socket to its object, which waits for the
/// server. `held` is a request that the server never lets end.
async fn socket_accepted_during_shutdown(held: &str) -> AcceptedSocket {
    let root = tempfile::tempdir().unwrap();
    let (owner, peer) = nodes(root.path()).await;
    let (mut silent, mut server) = (EchoServer::start().await, EchoServer::start().await);
    let held = tokio::spawn(get(format!(
        "http://{}{held}?at={}",
        owner.address, silent.address
    )));
    silent.accepted.recv().await.unwrap();
    let url = format!("ws://{}/accept?at={}", owner.address, server.address);
    let client = tokio::spawn(async move { ws_client::connect(&url, Default::default()).await });
    server.accepted.recv().await.unwrap();

    owner.terminate().await;
    server.release.send(true).unwrap();
    let client = client.await.unwrap();
    let client = client.unwrap_or_else(|error| panic!("{error}"));
    AcceptedSocket {
        client,
        held,
        owner,
        _silent: silent,
        _peer: peer,
        _root: root,
    }
}

/// The object has another request that runs, so it stays, and so does its socket.
/// The request ends by its own limit, and the stop does not cut it.
#[test]
fn accepted_socket_carries_messages_during_shutdown() {
    run(async {
        let mut accepted = socket_accepted_during_shutdown("/object").await;
        let client = &mut accepted.client;
        let ping = Frame::text(b"ping".to_vec().into());
        client.socket.write_frame(ping).await.unwrap();
        assert_eq!(&*client.socket.read_frame().await.unwrap().payload, b"ping");
        let (status, body) = accepted.held.await.unwrap().unwrap();
        let log = accepted.owner.exit().await;
        assert_eq!(status, 502, "{body}\n{log}");
        assert!(body.contains("handshake timed out"), "{body}\n{log}");
    });
}

/// The request that holds the node does not use the object, which leaves at once. Its
/// socket hears that the service restarts, and does not just break.
#[test]
fn accepted_socket_of_an_object_that_leaves_is_closed_cleanly() {
    run(async {
        let mut accepted = socket_accepted_during_shutdown("/worker").await;
        let frame = accepted.client.socket.read_frame().await;
        let log = accepted.owner.log.lock().unwrap().clone();
        let frame = frame.unwrap_or_else(|error| panic!("{error}\n{log}"));
        assert_eq!(frame.opcode, OpCode::Close);
        assert_eq!(frame.payload[..2], 1012_u16.to_be_bytes());
    });
}

/// The node that has the connection of a client stops. The object of the socket lives on
/// another node, or a Worker keeps the socket. The client hears that the service restarts
/// after its last whole message, and the object hears it from the client.
#[test]
fn a_socket_of_another_node_is_closed_cleanly() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (owner, ingress) = nodes(root.path()).await;
        let open = async |path: &str, say: &str| {
            let url = format!("ws://{}{path}", ingress.address);
            let connected = ws_client::connect(&url, Default::default()).await;
            let mut socket = connected
                .unwrap_or_else(|error| panic!("{path}: {error}"))
                .socket;
            let say = Frame::text(say.as_bytes().to_vec().into());
            socket.write_frame(say).await.unwrap();
            socket
        };
        let mut quiet = open("/accept", "ping").await;
        let mut kept = open("/keep", "ping").await;
        for socket in [&mut quiet, &mut kept] {
            assert_eq!(&*socket.read_frame().await.unwrap().payload, b"ping");
        }
        // This client reads only during the stop, so it is in the middle of a message.
        let mut busy = open("/accept", "flood").await;
        ingress.terminate().await;
        for (name, socket) in [
            ("quiet", &mut quiet),
            ("kept", &mut kept),
            ("busy", &mut busy),
        ] {
            let mut messages = 0;
            let close = loop {
                let frame = socket.read_frame().await;
                let frame = frame.unwrap_or_else(|error| panic!("{name}, {messages}: {error}"));
                if frame.opcode == OpCode::Close {
                    break frame.payload.to_vec();
                }
                assert_eq!(frame.payload.len(), 300_000, "{name}");
                assert!(frame.payload.iter().all(|byte| *byte == messages), "{name}");
                messages += 1;
            };
            assert_eq!(close[..2], 1012_u16.to_be_bytes(), "{name}");
            assert_eq!(&close[2..], b"service restart", "{name}");
        }
        ingress.exit().await;
        assert_eq!(
            owner.get("/closed").await.unwrap(),
            (200, "1012,service restart,true".into())
        );
    });
}

/// The client has closed, and nobody answers that. This gives what comes after the close.
async fn half_open(node: &Node, path: &str) -> JoinHandle<Vec<String>> {
    let url = format!("ws://{}{path}", node.address);
    let connected = ws_client::connect(&url, Default::default()).await;
    let connected = connected.unwrap_or_else(|error| panic!("{path}: {error}"));
    // A whole `WebSocket` refuses a message after its own close.
    let (mut read, mut write) = connected.socket.split(tokio::io::split);
    read.set_auto_close(false);
    write.write_frame(Frame::close(4001, b"bye")).await.unwrap();
    tokio::spawn(async move {
        let _open = write;
        let mut heard = Vec::new();
        loop {
            let mut unanswered = |_| async { Ok::<_, Infallible>(()) };
            let Ok(frame) = read.read_frame(&mut unanswered).await else {
                heard.push("the connection broke".into());
                return heard;
            };
            let payload = frame.payload.to_vec();
            if frame.opcode == OpCode::Close {
                let code = u16::from_be_bytes([payload[0], payload[1]]);
                let reason = String::from_utf8_lossy(&payload[2..]);
                heard.push(format!("{code} {reason}"));
                return heard;
            }
            heard.push(String::from_utf8(payload).unwrap());
        }
    })
}

/// A stop does not wait for an application that never answers a close. The client hears
/// that the service restarts, from a Worker, from an object, and from one on another node.
#[test]
fn a_half_open_socket_does_not_hold_a_stop() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (owner, ingress) = nodes(root.path()).await;
        for path in ["/half-object?answers", "/half-worker?answers"] {
            let heard = half_open(&ingress, path).await.await.unwrap();
            assert_eq!(heard, ["after", "4010 mine"], "{path}");
        }
        let waiting = [
            half_open(&owner, "/half-worker").await,
            half_open(&owner, "/half-object").await,
            half_open(&ingress, "/half-object").await,
        ];
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(waiting.iter().all(|heard| !heard.is_finished()));
        let stop = Instant::now();
        owner.terminate().await;
        for (at, heard) in waiting.into_iter().enumerate() {
            assert_eq!(heard.await.unwrap(), ["1012 service restart"], "{at}");
        }
        let log = owner.exit().await;
        let took = stop.elapsed();
        assert!(took < STOP_LIMIT, "the stop took {took:?}\n{log}");
        eprintln!("the stop took {took:?}");
    });
}
