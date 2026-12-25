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
use http_body_util::BodyExt as _;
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
const act = async (request) => {
  const { pathname } = new URL(request.url);
  if (!pathname.endsWith("made") && !pathname.endsWith("used")) return pass(request);
  const { webSocket } = await pass(request);
  if (pathname.endsWith("used")) webSocket.accept();
  return new Response(null, { status: 101, webSocket, headers: { "x-made": "yes" } });
};
export class Cell {
  fetch(request) { return act(request); }
}
export default {
  fetch(request, env) {
    return new URL(request.url).pathname.startsWith("/object")
      ? env.CELL.getByName("one").fetch(request)
      : act(request);
  },
};
// VERSION"#;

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
/// got when the other side closes. It answers `echo` with the same, closes at `close CODE
/// REASON`, and leaves without a close at `drop`, and at `half` inside of a message.
/// `/flood` sends 300 MiB, and `/refuse` is no socket.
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
            if request.uri().path() == "/refuse" {
                let refused = hyper::Response::builder().status(403);
                let refused = refused.body("the room is closed".to_string().boxed());
                return Ok(refused.unwrap());
            }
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
            Ok::<_, Infallible>(response.map(|body| body.map_err(|never| match never {}).boxed()))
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
                let text = String::from_utf8(frame.payload.to_vec()).unwrap();
                if let Some(close) = text.strip_prefix("close ") {
                    let (code, reason) = close.split_once(' ').unwrap();
                    let close = Frame::close(code.parse().unwrap(), reason.as_bytes());
                    socket.write_frame(close).await.unwrap();
                } else if text == "echo" {
                    socket
                        .write_frame(Frame::text(b"echo".to_vec().into()))
                        .await
                        .unwrap();
                } else if text == "drop" {
                    return;
                } else if text == "half" {
                    let half = Frame::new(false, OpCode::Text, None, b"half".to_vec().into());
                    socket.write_frame(half).await.unwrap();
                    return;
                } else {
                    assert_eq!(text, got.to_string());
                    got += 1;
                }
            }
        }
    }
}

fn close_of(frame: &Frame<'_>) -> String {
    if frame.payload.is_empty() {
        return "without a code".into();
    }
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
        Self::named(root, "node", &[]).await
    }

    async fn named(root: &Path, name: &str, env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            // As in a pod of 256 MiB.
            .env("CELLD_MAX_RSS_MB", "205")
            .env("CELLD_IDLE_EVICT_S", "10")
            .env("RUST_LOG", "warn")
            .envs(env.iter().copied())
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
        let opened = self.try_open(how, &server.address, path).await;
        opened.unwrap_or_else(|error| panic!("{how}: {error}\n{}", self.log.lock().unwrap()))
    }

    async fn try_open(&self, how: &str, at: &str, path: &str) -> Result<Client, ws_client::Error> {
        let url = format!("ws://{}/{how}?at={at}&path={path}", self.address);
        let mut socket = ws_client::connect(&url, Default::default()).await?.socket;
        socket.set_auto_close(false);
        Ok(Client(socket))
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

    async fn echoes(&mut self) -> bool {
        self.send("echo").await;
        self.next().await == Ok(b"echo".to_vec())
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
    deploy_version(root, "1").await;
}

async fn deploy_version(root: &Path, version: &str) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    let worker = WORKER.replace("VERSION", version);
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

/// Every way in which one side can end reaches the other one with its code. A side that
/// says none is 1000 for the other one, and one that is just gone is 1011.
#[test]
fn each_end_reaches_the_other_side() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path()).await;
        let mut server = Server::start().await;
        for how in ["worker", "object"] {
            let long = "r".repeat(123);
            for (close, there) in [
                (Frame::close(4002, b"bye"), "4002 bye".to_string()),
                (Frame::close(1000, b"done"), "1000 done".into()),
                (Frame::close(1001, b""), "1001 ".into()),
                (Frame::close(4999, long.as_bytes()), format!("4999 {long}")),
                (Frame::close_raw(vec![].into()), "1000 ".into()),
            ] {
                let mut client = node.open(how, &server, "/chat").await;
                assert!(client.echoes().await, "{how}");
                client.0.write_frame(close).await.unwrap();
                let got = timeout(Duration::from_secs(30), server.got.recv()).await;
                assert_eq!(got.expect(how), Some((0, there.clone())), "{how}");
            }
            let client = node.open(how, &server, "/chat").await;
            drop(client);
            let got = timeout(Duration::from_secs(30), server.got.recv()).await;
            let (_, end) = got.expect(how).unwrap();
            assert!(end.starts_with("1011"), "{how}: {end}");

            for (ask, here) in [
                ("close 4001 as you wish", "4001 as you wish"),
                ("close 1000 ok", "1000 ok"),
                ("close 1012 service restart", "1012 service restart"),
                ("close 1013 later", "1013 later"),
            ] {
                let mut client = node.open(how, &server, "/chat").await;
                client.send(ask).await;
                assert_eq!(client.next().await, Err(here.into()), "{how}: {ask}");
                let close = Frame::close(1000, b"");
                let _ = client.0.write_frame(close).await;
            }
            // Of a message that was cut nothing arrives.
            for ask in ["drop", "half"] {
                let mut client = node.open(how, &server, "/chat").await;
                client.send(ask).await;
                let end = client.next().await.unwrap_err();
                assert!(end.starts_with("1011"), "{how}, {ask}: {end}");
            }
            while server.got.try_recv().is_ok() {}
        }
    });
}

/// The object is on another node than the client, or passes the socket on with a response
/// of its own, or another Worker does between them.
#[test]
fn a_socket_passes_through_everything_between() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let first = Node::named(root.path(), "first", &[]).await;
        let mut server = Server::start().await;
        assert!(first.open("object", &server, "/chat").await.echoes().await);
        let second = Node::named(root.path(), "second", &[]).await;
        let at = &server.address;
        let again = |how: &str| format!("%2F{how}%3Fat%3D{at}%26path%3D%2Fchat");
        let direct = "%2Fchat".to_string();
        for (how, at, path) in [
            ("object", at, &direct),
            ("made", at, &direct),
            ("object-made", at, &direct),
            ("worker", &second.address, &again("object")),
            ("object", &second.address, &again("worker")),
        ] {
            let opened = second.try_open(how, at, path).await;
            let mut client = opened.unwrap_or_else(|error| panic!("{how}, {path}: {error}"));
            assert!(client.echoes().await, "{how}, {path}");
            for number in 0..MESSAGES {
                client.send(&number.to_string()).await;
            }
            client.send("go").await;
            for number in 0..MESSAGES {
                let message = client.next().await;
                assert_eq!(
                    message,
                    Ok(number.to_string().into_bytes()),
                    "{how}, {path}"
                );
            }
            let end = client.next().await;
            assert_eq!(
                end,
                Err("4002 the server has said all".into()),
                "{how}, {path}"
            );
            client.0.write_frame(Frame::close(4002, b"")).await.unwrap();
            // The socket of the first question has ended too.
            loop {
                let got = timeout(Duration::from_secs(30), server.got.recv()).await;
                if got.expect("the server hears no end").unwrap().0 == MESSAGES {
                    break;
                }
            }
        }
    });
}

/// The server answers a request for a socket with something else, or the application has
/// taken the socket for itself.
#[test]
fn a_client_without_a_socket_gets_an_answer() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path()).await;
        let server = Server::start().await;
        for how in ["worker", "object"] {
            let refused = node.try_open(how, &server.address, "/refuse").await;
            let Err(ws_client::Error::Declined(answer)) = refused else {
                panic!("{how}: a socket");
            };
            assert_eq!(answer.status, 403, "{how}");
            assert_eq!(answer.body, b"the room is closed", "{how}");
        }
        for how in ["used", "object-used"] {
            let refused = node.try_open(how, &server.address, "/chat").await;
            let Err(ws_client::Error::Declined(answer)) = refused else {
                panic!("{how}: a socket");
            };
            assert!(answer.status.is_server_error(), "{how}: {}", answer.status);
            let log = node.log.lock().unwrap().clone();
            let said = String::from_utf8_lossy(&answer.body).into_owned() + &log;
            assert!(said.contains("accept"), "{how}: {said}");
        }
        assert!(node.open("worker", &server, "/chat").await.echoes().await);
    });
}

/// One object can hold `CELLD_MAX_OUTBOUND_WEBSOCKETS` of them, and a Worker any number.
#[test]
fn many_sockets_pass_at_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let limit = [("CELLD_MAX_OUTBOUND_WEBSOCKETS", "50")];
        let node = Node::named(root.path(), "node", &limit).await;
        let server = Server::start().await;
        for (how, sockets) in [("worker", 100), ("object", 50)] {
            let open = (0..sockets).map(|_| node.open(how, &server, "/chat"));
            let mut open = futures_util::future::join_all(open).await;
            if how == "object" {
                let refused = node.try_open(how, &server.address, "/chat").await;
                assert!(refused.is_err(), "one more than the limit");
            }
            let echo = open.iter_mut().map(|client| client.echoes());
            let echo = futures_util::future::join_all(echo).await;
            assert!(echo.iter().all(|echo| *echo), "{how}: {echo:?}");
        }
    });
}

/// A new version of the application takes over. A socket goes on, or its client hears that
/// the service restarts. It never just breaks.
#[test]
fn a_new_version_does_not_break_a_socket() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DEPLOY_POLL_S", "1"),
            ("CELLD_DEPLOY_MAX_AGE_S", "3"),
        ];
        let node = Node::named(root.path(), "node", &env).await;
        let server = Server::start().await;
        let mut open = Vec::new();
        for how in ["worker", "object"] {
            open.push((how, node.open(how, &server, "/chat").await));
        }
        deploy_version(root.path(), "2").await;
        sleep(Duration::from_secs(8)).await;
        for (how, mut client) in open {
            let frame = Frame::text(b"echo".to_vec().into());
            let _ = client.0.write_frame(frame).await;
            let heard = client.next().await;
            eprintln!("{how}: {heard:?}");
            let restarts = matches!(&heard, Err(end) if end.starts_with("1012"));
            assert!(
                restarts || heard == Ok(b"echo".to_vec()),
                "{how}: {heard:?}"
            );
            assert!(
                node.open(how, &server, "/chat").await.echoes().await,
                "{how}"
            );
        }
    });
}
