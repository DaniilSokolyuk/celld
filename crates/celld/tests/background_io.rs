// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box runner: it boots the binary and polls TCP with wall-clock
// deadlines, outside the node's injected clock and filesystem.
#![allow(clippy::disallowed_methods)]

//! Work that outlives, or is resumed outside, the request that started it.
//!
//! Requests of one isolate interleave, so a promise that one request settles
//! can resume a continuation of another. That continuation must keep the
//! timers, fetches and calls it starts, and a request must still end when it
//! has nothing left to do: an old deployment generation unloads only then.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Once};
use std::time::{Duration, Instant};

use celld::deploy;

const CONFIG: &str = r#"{
  "name":"background", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const io = async (kind, env, upstream, ms = 50) => {
  if (kind === "rpc") return env.CELL.getByName("other").ping();
  if (kind === "fetch") return (await fetch(`${upstream}/${ms}`)).text();
  await sleep(ms);
  return "ok";
};

let flight;
let shared;

export class Cell extends DurableObject {
  state = "idle";
  // The event that runs the constructor starts this, and has ended when a
  // later request resumes it.
  constructor(ctx, env) {
    super(ctx, env);
    const resolved = new Promise((resolve) => { this.resolve = resolve; });
    ctx.blockConcurrencyWhile(async () => {
      void (async () => {
        try {
          const upstream = await resolved;
          this.state = "awaited";
          this.state += " " + await (await fetch(`${upstream}/50`)).text();
          await ctx.storage.put("result", "stored");
          this.state += " " + await ctx.storage.get("result");
          ctx.storage.sql.exec("CREATE TABLE t (v)");
          await ctx.storage.transaction(async () => {
            await sleep(10);
            ctx.storage.sql.exec("INSERT INTO t VALUES ('committed')");
          });
          this.state += " " + ctx.storage.sql.exec("SELECT v FROM t").one().v;
        } catch (error) {
          this.state += " error: " + error.message;
        }
      })();
    });
  }
  ping() { return "ok"; }
  // "run" leaves a transaction that a later message drives. The transaction
  // waits for a timer that belongs to "run", whose own timer has ended.
  webSocketMessage(socket, message) {
    if (message === "continue") return this.resume();
    let arm;
    const timer = new Promise((resolve) => { arm = resolve; }).then(() => sleep(10));
    const resumed = new Promise((resolve) => { this.resume = resolve; });
    this.ctx.waitUntil((async () => {
      await resumed;
      await this.ctx.storage.transaction(async () => {
        await sleep(600);
        arm();
        await timer;
      });
      this.state = "committed";
    })());
    this.ctx.waitUntil(sleep(300));
  }
  async fetch(request) {
    const url = new URL(request.url);
    const kind = url.searchParams.get("kind");
    const upstream = url.searchParams.get("upstream");
    switch (url.pathname) {
      case "/cell/state":
        return new Response(this.state);
      case "/cell/socket": {
        const [client, server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server);
        return new Response(null, { status: 101, webSocket: client });
      }
      // Background work that only a later request can resume.
      case "/cell/start": {
        const released = new Promise((resolve) => { this.release = resolve; });
        this.state = "waiting";
        (async () => {
          await released;
          this.state = "resumed";
          this.state = "done " + await io(kind, this.env, upstream);
        })();
        return new Response("started");
      }
      case "/cell/resolve":
        this.resolve(upstream);
        return new Response("resolved");
      case "/cell/release":
        this.release();
        return new Response("released");
      // The issue's loop: a signal cuts its only timer short.
      case "/cell/loop": {
        const { signal } = this.controller = new AbortController();
        this.state = "looping";
        (async () => {
          while (!signal.aborted) {
            await new Promise((resolve) => {
              const timer = setTimeout(done, 200);
              function done() { clearTimeout(timer); resolve(); }
              signal.addEventListener("abort", done, { once: true });
            });
          }
          this.state = "aborted";
          await sleep(10);
          this.state = "done";
        })();
        return new Response("started");
      }
      case "/cell/abort":
        this.controller.abort();
        return new Response("aborted");
      // Only the first request has an operation. The others wait for it.
      case "/cell/wait-until":
        this.shared ??= sleep(500);
        this.ctx.waitUntil(this.shared);
        return new Response("ok");
      case "/cell/lazy":
        this.ready ??= io(kind, this.env, upstream, 500);
        return new Response(await this.ready);
      case "/cell/throw":
        this.ctx.waitUntil(sleep(200).then(() => { this.state = "reported"; }));
        throw new Error("the object threw");
      // The turns until now, and those until the client left.
      case "/cell/forever":
        this.left = "never";
        request.signal.addEventListener("abort", () => { this.left = this.turns; });
        for (this.turns = 1; ; this.turns++) {
          this.state = `${this.turns} ${this.left}`;
          await sleep(1);
        }
    }
    return new Response("not found", { status: 404 });
  }
}

let reports = 0;

export default {
  fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    if (pathname !== "/throw" && pathname !== "/reject") return answer(request, env, ctx);
    ctx.waitUntil(sleep(200).then(() => { reports++; }));
    const error = new Error("the Worker threw");
    if (pathname === "/reject") return Promise.reject(error);
    throw error;
  },
};

async function answer(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/cell/"))
      return env.CELL.getByName(url.searchParams.get("cell")).fetch(request);
    const kind = url.searchParams.get("kind");
    const upstream = url.searchParams.get("upstream");
    switch (url.pathname) {
      // One request starts the shared work, and others wait for it.
      case "/start":
        flight = fetch(upstream + "/1000", { signal: AbortSignal.timeout(5000) })
          .then((response) => response.text())
          .catch((error) => "failed: " + error.message);
        return new Response(await flight);
      case "/join": {
        const value = await flight;
        return new Response(value + (kind ? " " + await io(kind, env, upstream, 300) : ""));
      }
      case "/wait-until":
        shared ??= sleep(500);
        ctx.waitUntil(shared);
        return new Response("ok");
      case "/reports":
        return new Response(`${reports}`);
    }
    return new Response("ready");
}
"#;

/// An HTTP server that answers `/N` with "ok" after N milliseconds.
fn upstream() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            std::thread::spawn(move || {
                let mut stream = stream.unwrap();
                let mut line = String::new();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                reader.read_line(&mut line).unwrap();
                let delay = line.split(['/', ' ']).nth(2).unwrap().parse().unwrap();
                std::thread::sleep(Duration::from_millis(delay));
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                );
            });
        }
    });
    format!("http://{address}")
}

fn deploy(root: &Path) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // The deploy library takes one host runtime for the whole process.
    static HOST: Once = Once::new();
    HOST.call_once(|| {
        let host = Box::leak(Box::new(tokio::runtime::Runtime::new().unwrap()));
        celld::asyncrt::set_host_handle(host.handle().clone());
    });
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
    runtime.block_on(async {
        let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
        celld::wake_format::ensure_ready(&bucket).await.unwrap();
        deploy::write(&bucket, &built).await.unwrap();
    });
}

struct Node {
    child: Child,
    public: String,
    internal: String,
    _project: tempfile::TempDir,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    fn start(env: &[(&str, &str)]) -> Self {
        let project = tempfile::tempdir().unwrap();
        let root = project.path();
        std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
        std::fs::write(root.join("index.js"), WORKER).unwrap();
        deploy(root);
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join("node"))
            .env("CELLD_NODE", "node")
            // Requests share module state only when they share an isolate.
            .env("CELLD_MAX_STATELESS_ISOLATES", "1")
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let (announce, announced) = mpsc::channel();
        let output = BufReader::new(child.stdout.take().unwrap());
        std::thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                let _ = announce.send(line);
            }
        });
        let (mut public, mut internal) = (None, None);
        while public.is_none() || internal.is_none() {
            let line = announced
                .recv_timeout(Duration::from_secs(60))
                .expect("celld announces its listeners");
            for (prefix, address) in [
                ("celld listening on ", &mut public),
                ("celld internal listening on ", &mut internal),
            ] {
                if let Some(rest) = line.strip_prefix(prefix) {
                    *address = rest.split(' ').next().map(str::to_owned);
                }
            }
        }
        let node = Self {
            child,
            public: public.unwrap(),
            internal: internal.unwrap(),
            _project: project,
        };
        node.wait_for("/", "ready");
        node
    }

    fn send(&self, path: &str) -> TcpStream {
        let mut stream = TcpStream::connect(&self.public).unwrap();
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        stream
    }

    /// The body, or why there is none within ten seconds.
    fn get(&self, path: &str) -> String {
        receive(self.send(path))
    }

    fn wait_for(&self, path: &str, expected: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let seen = self.get(path);
            if seen == expected {
                return;
            }
            assert!(Instant::now() < deadline, "{path} is still {seen:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Wait until no isolate holds a request. One that never ends keeps its
    /// deployment generation loaded.
    fn wait_for_no_requests(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut stream = TcpStream::connect(&self.internal).unwrap();
            write!(
                stream,
                "GET /state HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let state: serde_json::Value = serde_json::from_str(&receive(stream)).unwrap();
            let isolates = &state["deployment"]["isolates"];
            let mut requests = Vec::new();
            count_requests(isolates, &mut requests);
            assert!(!requests.is_empty(), "no request count in {state}");
            if requests.iter().all(|requests| *requests == 0) {
                return;
            }
            assert!(Instant::now() < deadline, "requests remain: {isolates}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

fn count_requests(value: &serde_json::Value, found: &mut Vec<u64>) {
    if let Some(object) = value.as_object() {
        for (key, value) in object {
            match value.as_u64() {
                Some(requests) if key == "requests" => found.push(requests),
                _ => count_requests(value, found),
            }
        }
    }
}

fn receive(mut stream: TcpStream) -> String {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut response = Vec::new();
    if let Err(error) = stream.read_to_end(&mut response) {
        return format!("no response: {error}");
    }
    let response = String::from_utf8(response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or_default();
    if !head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return body.to_owned();
    }
    let mut rest = body;
    let mut decoded = String::new();
    while let Some((size, chunk)) = rest.split_once("\r\n") {
        let size = usize::from_str_radix(size, 16).unwrap();
        decoded.push_str(&chunk[..size]);
        rest = chunk[size..].trim_start_matches("\r\n");
    }
    decoded
}

/// denoland/celld#289: the request that started the work has ended.
#[test]
fn work_resumed_after_its_request_ended_keeps_its_io() {
    let node = Node::start(&[]);
    let upstream = upstream();
    for kind in ["timer", "fetch", "rpc"] {
        let query = format!("?cell={kind}&kind={kind}&upstream={upstream}");
        assert_eq!(node.get(&format!("/cell/start{query}")), "started");
        node.wait_for_no_requests();
        assert_eq!(node.get(&format!("/cell/release{query}")), "released");
        node.wait_for(&format!("/cell/state{query}"), "done ok");
    }
    node.wait_for_no_requests();
}

/// denoland/celld#277: the constructor's event started the work, and a later
/// request resumes it. Its storage has to wait at the input gate of an event
/// that is still there.
#[test]
fn work_resumed_after_its_constructor_ended_can_write() {
    let node = Node::start(&[]);
    let query = format!("?cell=constructed&upstream={}", upstream());
    assert_eq!(node.get(&format!("/cell/state{query}")), "idle");
    node.wait_for_no_requests();
    assert_eq!(node.get(&format!("/cell/resolve{query}")), "resolved");
    let state = format!("/cell/state{query}");
    node.wait_for(&state, "awaited ok stored committed");
    node.wait_for_no_requests();
}

/// denoland/celld#309: the request that started the work still runs, but the
/// timer that kept it is cancelled in the turn that resumes the work.
#[test]
fn work_resumed_as_its_request_ends_keeps_its_timer() {
    let node = Node::start(&[]);
    for cell in 0..8 {
        assert_eq!(node.get(&format!("/cell/loop?cell={cell}")), "started");
    }
    std::thread::sleep(Duration::from_millis(300));
    for cell in 0..8 {
        assert_eq!(node.get(&format!("/cell/abort?cell={cell}")), "aborted");
    }
    for cell in 0..8 {
        node.wait_for(&format!("/cell/state?cell={cell}"), "done");
    }
    node.wait_for_no_requests();
}

/// The event that opened a transaction has no operation left, and waits for
/// the transaction. The transaction waits for a timer of that event. Only a
/// WebSocket event waits this way: one with a request id polls its mailbox.
#[test]
fn a_transaction_gets_a_timer_of_the_event_that_waits_for_it() {
    let node = Node::start(&[]);
    let mut socket = TcpStream::connect(&node.public).unwrap();
    write!(
        socket,
        "GET /cell/socket?cell=one HTTP/1.1\r\nHost: localhost\r\n\
         Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    )
    .unwrap();
    let mut status = String::new();
    BufReader::new(socket.try_clone().unwrap())
        .read_line(&mut status)
        .unwrap();
    assert!(status.contains(" 101 "), "{status}");
    for message in ["run", "continue"] {
        // A final text frame with a zero mask.
        socket
            .write_all(&[0x81, 0x80 | message.len() as u8, 0, 0, 0, 0])
            .unwrap();
        socket.write_all(message.as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }
    node.wait_for("/cell/state?cell=one", "committed");
    node.wait_for_no_requests();
}

/// denoland/celld#258: another request settles the `waitUntil` promise.
#[test]
fn a_request_ends_when_another_settles_its_wait_until() {
    let node = Node::start(&[]);
    for path in ["/cell/wait-until?cell=one", "/wait-until"] {
        for _ in 0..5 {
            assert_eq!(node.get(path), "ok");
        }
    }
    node.wait_for_no_requests();
}

/// An error reporter gives its report to `waitUntil` and throws the error
/// again. The caller hears of the error, and the report still leaves.
#[test]
fn work_given_to_wait_until_outlives_a_throw() {
    let node = Node::start(&[]);
    for (sent, path) in ["/reject", "/throw"].into_iter().enumerate() {
        let said = node.get(path);
        assert!(said.contains("the Worker threw"), "{path}: {said}");
        node.wait_for("/reports", &(sent + 1).to_string());
    }
    let said = node.get("/cell/throw?cell=one");
    assert!(said.contains("the object threw"), "{said}");
    node.wait_for("/cell/state?cell=one", "reported");
    node.wait_for_no_requests();
}

/// denoland/celld#316 and #319: a stateless request resumes in the turn of
/// the request whose promise it awaited, and then starts its own work.
#[test]
fn a_stateless_request_keeps_the_io_it_starts_in_another_turn() {
    let node = Node::start(&[]);
    let upstream = upstream();
    for kind in ["timer", "fetch", "rpc"] {
        let start = node.send(&format!("/start?upstream={upstream}"));
        std::thread::sleep(Duration::from_millis(300));
        let join = node.send(&format!("/join?kind={kind}&upstream={upstream}"));
        assert_eq!(receive(start), "ok");
        assert_eq!(receive(join), "ok ok", "{kind}");
    }
    node.wait_for_no_requests();
}

/// denoland/celld#294: the client that started an object's shared work left.
#[test]
fn an_object_keeps_the_io_of_a_cancelled_request() {
    let node = Node::start(&[]);
    let upstream = upstream();
    for kind in ["timer", "fetch"] {
        let path = format!("/cell/lazy?cell={kind}&kind={kind}&upstream={upstream}");
        let cancelled = node.send(&path);
        std::thread::sleep(Duration::from_millis(200));
        drop(cancelled);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(node.get(&path), "ok", "{kind}");
    }
    node.wait_for_no_requests();
}

/// A cancelled handler that never ends must not outlive the handler budget. It
/// runs on when its client leaves, and the object answers others all the time.
#[test]
fn a_cancelled_handler_ends_at_its_budget() {
    let node = Node::start(&[("CELLD_HANDLER_BUDGET_S", "5")]);
    let state = || {
        let answer = node.get("/cell/state?cell=one");
        let numbers = answer.split_once(' ');
        let numbers = numbers.map(|(turns, left)| (turns.parse::<u64>(), left.parse::<u64>().ok()));
        match numbers {
            Some((Ok(turns), left)) => Some((turns, left)),
            _ if answer == "idle" => None,
            _ => panic!("the object answered {answer:?}"),
        }
    };
    // A client that leaves before the handler begins has asked for nothing.
    let cancelled = node.send("/cell/forever?cell=one");
    let deadline = Instant::now() + Duration::from_secs(60);
    while state().is_none() {
        assert!(Instant::now() < deadline, "the handler does not begin");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(cancelled);
    node.wait_for_no_requests();
    let (turns, left) = state().expect("the object is not reset");
    let left = left.expect("the budget ended the handler before its client left");
    assert!(turns > left, "the handler stopped at {left}");
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(state().unwrap().0, turns, "the handler still runs");
}

/// denoland/celld#317: the client that started stateless shared work left.
/// The work ends with its request, so the promise must reject.
#[test]
fn a_cancelled_stateless_request_rejects_its_shared_work() {
    let node = Node::start(&[]);
    let upstream = upstream();
    let cancelled = node.send(&format!("/start?upstream={upstream}"));
    std::thread::sleep(Duration::from_millis(200));
    let waiting = node.send("/join");
    std::thread::sleep(Duration::from_millis(200));
    drop(cancelled);
    let expected = "failed: The client has disconnected";
    assert_eq!(receive(waiting), expected);
    assert_eq!(node.get("/join"), expected);
    node.wait_for_no_requests();
}
