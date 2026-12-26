// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A node that runs long SQL statements while the rest of its work goes on.
//!
//! A statement is synchronous, so it holds a thread until it ends. The Tokio
//! workers that run it also accept connections, answer the health check, and
//! take the log appends of the other nodes.

use std::future::Future;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, Payload};
use futures_util::future::join_all;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

/// A readiness probe usually gives a node one second.
const LIMIT: Duration = Duration::from_secs(1);

/// A write waits for its proof too. The store of this test is a file that syncs each one, and
/// a busy disk alone can take a second for that. It still has to end within the statements.
const WRITE_LIMIT: Duration = Duration::from_secs(10);

/// An isolate runs one turn at a time and houses up to 32 objects, and a node
/// fills one isolate before it starts the next. Objects this far apart in the
/// order of their start are in different isolates.
const ISOLATE: usize = 32;

/// How long the statements run together. The other calls must all fall inside.
const STATEMENT: Duration = Duration::from_secs(6);

const HEALTH: &str = "/.well-known/celld/health";

const CONFIG: &str = r#"{
  "name":"long", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const wait = (ms) => new Promise((done) => setTimeout(done, ms));

export default {
  async fetch(request, env, ctx) {
    const [, room] = new URL(request.url).pathname.split("/");
    if (room === "worker") {
      // Both timers end at once, so nothing pauses between the two turns.
      const answer = wait(50), after = wait(50);
      ctx.waitUntil(after.then(() => {
        // The clock of a Worker stands still during a turn.
        for (let left = 4e9; left > 0; left--);
      }));
      await answer;
      return new Response("answered");
    }
    if (!room) return new Response("ok");
    return env.ROOM.get(env.ROOM.idFromName(room)).fetch(request);
  },
};

export class Room extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  count(rows) {
    return this.sql.exec(
      `WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < ?)
       SELECT count(*) AS n FROM c`, Number(rows)).one().n;
  }
  async fetch(request) {
    const params = new URL(request.url).searchParams;
    const count = params.get("count");
    if (request.headers.get("upgrade") === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener("message", ({ data }) => {
        server.send("begun");
        if (data > 0) for (let left = Number(data); left > 0; left--);
        else this.count(-data);
        server.send("ended");
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (count) {
      this.sql.exec("INSERT INTO kept VALUES ('before')");
      const rows = this.count(count);
      this.sql.exec("INSERT INTO kept VALUES ('after')");
      return new Response(String(rows));
    }
    const value = params.get("put");
    if (value) this.sql.exec("INSERT INTO kept VALUES (?)", value);
    const rows = this.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    return new Response(rows.map((row) => row.value).join());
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
    _child: Child,
    address: String,
    log: Arc<Mutex<String>>,
    client: reqwest::Client,
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut log = log.lock().unwrap();
            log.push_str(&line);
            log.push('\n');
        }
    });
}

impl Node {
    async fn start(root: &Path, name: &str, workers: usize) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_TOKIO_THREADS", workers.to_string())
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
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
            _child: child,
            address,
            log,
            client: reqwest::Client::builder()
                .no_proxy()
                // Each call of the probes opens a connection, as a probe does.
                .pool_max_idle_per_host(0)
                .timeout(Duration::from_secs(120))
                .build()
                .unwrap(),
        };
        while node.get(HEALTH).await.0 != 200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node
    }

    async fn get(&self, path: &str) -> (u16, String) {
        let url = format!("http://{}{path}", self.address);
        match self.client.get(url).send().await {
            Ok(reply) => (
                reply.status().as_u16(),
                reply.text().await.unwrap_or_default(),
            ),
            Err(error) => (0, format!("{error:?}")),
        }
    }

    async fn wait_for(&self, text: &str) {
        let started = Instant::now();
        while !self.log.lock().unwrap().contains(text) {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "no {text:?} in\n{}",
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    /// The rows that this machine counts in [`STATEMENT`].
    async fn rows_of_a_long_statement(&self) -> u64 {
        const ROWS: u64 = 1_000_000;
        let started = Instant::now();
        let reply = self.get(&format!("/0?count={ROWS}")).await;
        assert_eq!(reply, (200, ROWS.to_string()));
        (ROWS as f64 * STATEMENT.as_secs_f64() / started.elapsed().as_secs_f64()) as u64
    }
}

impl Node {
    /// Fill this many isolates with objects, and measure the rows of a long
    /// statement.
    async fn fill_isolates(&self, isolates: usize) -> u64 {
        for room in 0..isolates * ISOLATE {
            assert_eq!(self.get(&format!("/{room}")).await.0, 200);
        }
        self.rows_of_a_long_statement().await
    }

    /// Every write that the client saw succeed is in the object.
    async fn assert_kept(&self, room: &str, seen: &Seen) {
        let kept = self.get(&format!("/{room}")).await.1;
        let kept: Vec<_> = kept.split(',').collect();
        for call in &seen.done {
            assert!(
                kept.contains(&call.to_string().as_str()),
                "{room} lost {call}: {kept:?}"
            );
        }
    }
}

/// What a client saw that repeated one call.
struct Seen {
    /// The calls that succeeded, by their number.
    done: Vec<usize>,
    failed: Vec<String>,
    slowest: Duration,
}

impl Seen {
    fn assert_quick(&self, name: &str) {
        self.assert_within(LIMIT, name);
    }

    fn assert_within(&self, limit: Duration, name: &str) {
        let Self {
            done,
            failed,
            slowest,
        } = self;
        let done = done.len();
        assert!(
            failed.is_empty() && done > 5 && *slowest < limit,
            "{name}: {done} calls, the slowest took {slowest:?}, failed: {failed:?}"
        );
    }
}

/// Repeat a call until `ended`.
async fn probe(node: &Node, path: impl Fn(usize) -> String, ended: &AtomicBool) -> Seen {
    let (mut done, mut failed, mut slowest) = (Vec::new(), Vec::new(), Duration::ZERO);
    for call in 0.. {
        let started = Instant::now();
        let (status, body) = node.get(&path(call)).await;
        slowest = slowest.max(started.elapsed());
        match status {
            200 => done.push(call),
            _ => failed.push(format!("{status} {body}")),
        }
        if ended.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Seen {
        done,
        failed,
        slowest,
    }
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(240), test).await })
        .expect("the test timed out");
}

/// Run a statement in each of these objects, and `calls` until all have ended.
async fn during<T>(
    node: &Node,
    heavy: &[usize],
    rows: u64,
    ended: &AtomicBool,
    calls: impl Future<Output = T>,
) -> T {
    let statements = async {
        let started = Instant::now();
        let paths = heavy.iter().map(|room| format!("/{room}?count={rows}"));
        let replies = join_all(paths.map(|path| async move { node.get(&path).await })).await;
        ended.store(true, Ordering::SeqCst);
        for reply in replies {
            assert_eq!(reply, (200, rows.to_string()));
        }
        assert!(
            started.elapsed() > STATEMENT / 2,
            "the statements were short"
        );
    };
    tokio::join!(statements, calls).1
}

/// The first node runs more statements at once than it has workers. The second
/// one writes, and its follower is the first one.
#[test]
fn long_statements_on_every_worker_do_not_stop_the_node() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let (first, second) = tokio::join!(
            Node::start(root.path(), "first", 2),
            Node::start(root.path(), "second", 2)
        );
        first.wait_for("fleet acks enabled").await;
        second.wait_for("fleet acks enabled").await;
        let rows = first.fill_isolates(4).await;
        assert_eq!(second.get("/remote?put=x").await.0, 200);

        let heavy = [1, ISOLATE + 1, 2 * ISOLATE + 1];
        let ended = AtomicBool::new(false);
        let calls = async {
            tokio::join!(
                probe(&first, |_| HEALTH.into(), &ended),
                probe(&first, |_| format!("/{}", 3 * ISOLATE), &ended),
                probe(&second, |n| format!("/remote?put={n}"), &ended),
            )
        };
        let (health, read, neighbour) = during(&first, &heavy, rows, &ended, calls).await;
        // Each object did its work in order, and no confirmed write is lost.
        for room in heavy {
            assert_eq!(first.get(&format!("/{room}")).await.1, "before,after");
        }
        second.assert_kept("remote", &neighbour).await;
        health.assert_quick("the health check");
        read.assert_quick("a read of another object");
        // It waits for the first node to take it, and for the store.
        neighbour.assert_within(WRITE_LIMIT, "a write of the neighbour");
    });
}

/// Statements hold every worker that a turn can have, and the turns of the
/// other isolates go on.
#[test]
fn long_statements_do_not_stop_the_other_isolates() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", 2).await;
        let rows = node.fill_isolates(4).await;
        let ended = AtomicBool::new(false);
        let other = 3 * ISOLATE;
        let calls = async {
            tokio::join!(
                probe(&node, |_| "/".into(), &ended),
                probe(&node, |_| format!("/{}", other + 1), &ended),
                probe(&node, |n| format!("/{other}?put={n}"), &ended),
            )
        };
        let heavy = [1, ISOLATE + 1, 2 * ISOLATE + 1];
        let (worker, object, write) = during(&node, &heavy, rows, &ended, calls).await;
        node.assert_kept(&other.to_string(), &write).await;
        worker.assert_quick("a Worker without an object");
        object.assert_quick("a read of another object");
        write.assert_within(WRITE_LIMIT, "a write of another object");
    });
}

/// Tokio keeps the task that a turn woke last, here the one that sends the
/// answer, for the same worker. It must not wait for the next turn there.
#[test]
fn an_answer_leaves_before_the_long_turn_after_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", 2).await;
        // In the first request of a node the two timers do not end together.
        assert_eq!(node.get("/").await.0, 200);
        let started = Instant::now();
        assert_eq!(node.get("/worker").await, (200, "answered".into()));
        assert!(started.elapsed() < LIMIT, "{:?}", started.elapsed());
    });
}

/// Tokio keeps the task that writes to the socket for the worker of the turn that
/// sent the message. The turn goes on, in a statement or in JavaScript.
#[test]
fn a_message_leaves_during_the_long_turn_that_sent_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", 1).await;
        let rows = node.rows_of_a_long_statement().await;
        let url = format!("ws://{}/1", node.address);
        let connected = ws_client::connect(&url, Default::default()).await;
        let mut socket = connected.unwrap_or_else(|error| panic!("{error}")).socket;
        for work in [format!("-{rows}"), "6000000000".into()] {
            let started = Instant::now();
            let message = Frame::text(Payload::Borrowed(work.as_bytes()));
            socket.write_frame(message).await.unwrap();
            assert_eq!(*socket.read_frame().await.unwrap().payload, *b"begun");
            let begun = started.elapsed();
            assert_eq!(*socket.read_frame().await.unwrap().payload, *b"ended");
            let ended = started.elapsed();
            assert!(ended > 2 * LIMIT, "the turn was short: {ended:?}");
            assert!(begun < LIMIT, "{work}: {begun:?} of {ended:?}");
        }
    });
}
