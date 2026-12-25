// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A socket that the application got from `fetch()` and returned to its client. The
//! server is not celld: it sends as fast as the connection takes it, and has no limit of
//! its own. An object that returned such a socket is idle after 10 seconds, the time
//! after which Cloudflare can evict one.

use std::convert::Infallible;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode, Payload};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const MIB: usize = 1 << 20;
const MESSAGES: usize = 3000;
const IDLE: Duration = Duration::from_secs(12);

const CONFIG: &str = r#"{
  "name":"fetched", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
const pass = (request) => {
  const url = new URL(request.url);
  return fetch(`http://${url.searchParams.get("at")}${url.searchParams.get("path")}`, request);
};
export class Cell {
  fetch(request) { return pass(request); }
}
export default {
  fetch(request, env) {
    return new URL(request.url).pathname === "/object"
      ? env.CELL.getByName("one").fetch(request)
      : pass(request);
  },
};"#;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { timeout(Duration::from_secs(180), test).await })
        .expect("the test timed out");
}

/// `/chat` takes messages, answers `go` with [`MESSAGES`] and a close, and tells what it
/// got when the other side closes. `/flood` sends 300 MiB.
struct Server {
    address: String,
    /// The number of messages, and the code and the reason of the close.
    got: mpsc::UnboundedReceiver<(usize, String)>,
    /// MiB of `/flood` that the connection has taken.
    sent: Arc<AtomicUsize>,
}

impl Server {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (told, got) = mpsc::unbounded_channel();
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, told.clone(), counter.clone()));
            }
        });
        Self { address, got, sent }
    }
}

async fn serve(
    stream: TcpStream,
    told: mpsc::UnboundedSender<(usize, String)>,
    sent: Arc<AtomicUsize>,
) {
    let service = service_fn(|mut request| {
        let (told, sent) = (told.clone(), sent.clone());
        async move {
            let flood = request.uri().path() == "/flood";
            let (response, socket) = fastwebsockets::upgrade::upgrade(&mut request).unwrap();
            tokio::spawn(async move {
                let mut socket = socket.await.unwrap();
                socket.set_auto_close(false);
                if flood {
                    let data = vec![7; MIB];
                    for _ in 0..300 {
                        let frame = Frame::binary(Payload::Borrowed(&data));
                        if socket.write_frame(frame).await.is_err() {
                            return;
                        }
                        sent.fetch_add(1, Ordering::SeqCst);
                    }
                }
                chat(socket, told).await;
            });
            Ok::<_, Infallible>(response)
        }
    });
    let _ = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
}

type Socket = fastwebsockets::WebSocket<TokioIo<hyper::upgrade::Upgraded>>;

async fn chat(mut socket: Socket, told: mpsc::UnboundedSender<(usize, String)>) {
    let mut got = 0;
    loop {
        let Ok(frame) = socket.read_frame().await else {
            let _ = told.send((got, "the connection broke".into()));
            return;
        };
        match frame.opcode {
            OpCode::Close => {
                let _ = told.send((got, close_of(&frame)));
                let _ = socket.write_frame(Frame::close_raw(frame.payload)).await;
                return;
            }
            _ if &*frame.payload == b"go" => {
                for number in 0..MESSAGES {
                    let text = number.to_string();
                    let frame = Frame::text(Payload::Borrowed(text.as_bytes()));
                    socket.write_frame(frame).await.unwrap();
                }
                let close = Frame::close(4002, b"the server has said all");
                socket.write_frame(close).await.unwrap();
            }
            _ => {
                assert_eq!(*frame.payload, *got.to_string().as_bytes());
                got += 1;
            }
        }
    }
}

fn close_of(frame: &Frame<'_>) -> String {
    let code = u16::from_be_bytes([frame.payload[0], frame.payload[1]]);
    format!("{code} {}", String::from_utf8_lossy(&frame.payload[2..]))
}

struct Node {
    child: Child,
    address: String,
    log: Arc<Mutex<String>>,
}

impl Node {
    async fn start(root: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join("node"))
            .env("CELLD_NODE", "node")
            // As in a pod of 256 MiB.
            .env("CELLD_MAX_RSS_MB", "205")
            .env("CELLD_IDLE_EVICT_S", "10")
            .env("RUST_LOG", "warn")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stderr.take().unwrap(), log.clone());
        capture(child.stdout.take().unwrap(), log.clone());
        let address = loop {
            sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            let mut lines = log.lines();
            if let Some(line) = lines.find_map(|line| line.strip_prefix("celld listening on ")) {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        Self {
            child,
            address,
            log,
        }
    }

    async fn open(&self, how: &str, server: &Server, path: &str) -> Client {
        let at = &server.address;
        let url = format!("ws://{}/{how}?at={at}&path={path}", self.address);
        let opened = ws_client::connect(&url, Default::default()).await;
        let mut socket = opened
            .unwrap_or_else(|error| panic!("{how}: {error}\n{}", self.log.lock().unwrap()))
            .socket;
        socket.set_auto_close(false);
        Client(socket)
    }

    async fn rss_mib(&self) -> usize {
        let pid = self.child.id().unwrap().to_string();
        let mut ps = Command::new("ps");
        let output = ps.args(["-o", "rss=", "-p", &pid]).output().await.unwrap();
        let kib = String::from_utf8(output.stdout).unwrap();
        kib.trim().parse::<usize>().unwrap() / 1024
    }
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            log.lock().unwrap().push_str(&format!("{line}\n"));
        }
    });
}

struct Client(Socket);

impl Client {
    async fn send(&mut self, text: &str) {
        let frame = Frame::text(Payload::Borrowed(text.as_bytes()));
        self.0.write_frame(frame).await.unwrap();
    }

    /// The next message, or the code and the reason of the close as an error.
    async fn next(&mut self) -> Result<Vec<u8>, String> {
        let frame = timeout(Duration::from_secs(30), self.0.read_frame()).await;
        let frame = frame.map_err(|_| "the socket says nothing".to_string())?;
        let frame = frame.map_err(|error| format!("the connection broke: {error}"))?;
        match frame.opcode {
            OpCode::Close => Err(close_of(&frame)),
            _ => Ok(frame.payload.to_vec()),
        }
    }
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

/// Everything that one side said before its close reaches the other one, and then the
/// close. The sockets were silent for longer than an object stays idle.
#[test]
fn many_messages_and_a_close_at_once_arrive_on_the_other_side() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path()).await;
        let mut server = Server::start().await;
        let mut open = Vec::new();
        for how in ["worker", "object"] {
            for from_client in [true, false] {
                open.push((how, from_client, node.open(how, &server, "/chat").await));
            }
        }
        sleep(IDLE).await;
        for (how, from_client, mut client) in open {
            if from_client {
                for number in 0..MESSAGES {
                    client.send(&number.to_string()).await;
                }
                let close = Frame::close(4001, b"the client has said all");
                client.0.write_frame(close).await.unwrap();
                let got = timeout(Duration::from_secs(30), server.got.recv()).await;
                let expected = (MESSAGES, "4001 the client has said all".to_string());
                assert_eq!(got.expect(how), Some(expected), "{how}");
            } else {
                client.send("go").await;
                for number in 0..MESSAGES {
                    let message = client.next().await;
                    assert_eq!(message, Ok(number.to_string().into_bytes()), "{how}");
                }
                let close = client.next().await;
                assert_eq!(close, Err("4002 the server has said all".into()), "{how}");
            }
        }
    });
}

/// The server sends 300 MiB, and the client reads nothing for a while. The node holds
/// back the server and not the messages, and the client gets all of them in the end.
#[test]
fn a_client_that_does_not_read_holds_back_the_server() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        for how in ["worker", "object"] {
            let node = Node::start(root.path()).await;
            let server = Server::start().await;
            // What the node takes for its first socket is no part of the measurement.
            let mut first = node.open(how, &server, "/chat").await;
            first.send("go").await;
            while first.next().await.is_ok() {}
            let before = node.rss_mib().await;

            let mut client = node.open(how, &server, "/flood").await;
            let mut peak = before;
            for _ in 0..200 {
                sleep(Duration::from_millis(50)).await;
                peak = peak.max(node.rss_mib().await);
            }
            let taken = server.sent.load(Ordering::SeqCst);
            eprintln!("{how}: {before} MiB, then {peak} MiB, the server has sent {taken} MiB");
            assert!(peak < before + 32, "{how}: {before} MiB, then {peak} MiB");
            for number in 0..300 {
                let message = client.next().await.map(|message| message.len());
                assert_eq!(message, Ok(MIB), "{how}: message {number}");
            }
        }
    });
}

/// The client hears that the service restarts, and its connection does not just break.
#[test]
fn a_node_that_stops_closes_the_socket_with_1012() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let mut node = Node::start(root.path()).await;
        let server = Server::start().await;
        let mut open = Vec::new();
        for how in ["worker", "object"] {
            open.push((how, node.open(how, &server, "/chat").await));
        }
        let pid = node.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        for (how, client) in &mut open {
            let end = client.next().await.unwrap_err();
            assert!(end.starts_with("1012"), "{how}: {end}");
        }
        drop(open);
        node.child.wait().await.unwrap();
    });
}
