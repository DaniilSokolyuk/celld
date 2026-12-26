// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Objects that leave memory after a second without a request.
//!
//! Each instance of an object writes a row of its own when it is made, so the rows
//! say how often the object slept. A test that shows something about sleep checks
//! that the object did sleep.
//!
//! The ignored tests show defects that are not fixed yet, and differences from Cloudflare,
//! whose documentation of the lifecycle of an object is the measure. Run them with
//! `--ignored`.
//!
//! A test makes the bucket slow with the write lock of its file: every write waits,
//! and every read goes on. The lease of the node is long enough for that.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode, Payload};
use futures_util::future::join_all;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { timeout(Duration::from_secs(240), test).await })
        .expect("the test timed out");
}

const CONFIG: &str = r#"{
  "name":"sleep", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-04-07",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "worker_loaders":[{"binding":"LOADER"}],
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room", "Child"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
// The objects of a test share an isolate, and so they share this.
const shared = {};

// A Worker that the object loads. Its work tells another object of its end.
const LOADED = `
import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const work = async (url) => {
  const { origin, searchParams } = new URL(url);
  await wait(Number(searchParams.get("ms")));
  await fetch(origin + "/" + searchParams.get("tell") + "/put?value=end");
};
export class Inner extends DurableObject {
  async later(url) {
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
    this.ctx.waitUntil(work(url).then(() =>
      this.ctx.storage.sql.exec("INSERT INTO kept VALUES ('end')")));
  }
  async kept() { return this.ctx.storage.sql.exec("SELECT value FROM kept").toArray().length; }
}
export default {
  fetch(request, env, ctx) {
    const done = work(request.url);
    if (new URL(request.url).pathname.endsWith("wait-until")) ctx.waitUntil(done);
    return new Response("begun");
  },
};
`;

class Base extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.me = crypto.randomUUID().slice(0, 8);
    const { sql } = ctx.storage;
    sql.exec("CREATE TABLE IF NOT EXISTS births (me TEXT)");
    sql.exec("CREATE TABLE IF NOT EXISTS rows (value TEXT, me TEXT)");
    sql.exec("INSERT INTO births VALUES (?)", this.me);
  }
  add(value) { this.ctx.storage.sql.exec("INSERT INTO rows VALUES (?, ?)", value, this.me); }
  rows() { return this.ctx.storage.sql.exec("SELECT value, me FROM rows ORDER BY rowid").toArray(); }
  state() {
    const births = this.ctx.storage.sql.exec("SELECT count(*) AS n FROM births").one().n;
    return { births, me: this.me, rows: this.rows().map((row) => row.value) };
  }
  // Work of `ms` that ends with a row. The log tells of it when the row is refused.
  async work(ms) {
    this.add("begin");
    try {
      await wait(ms);
      this.add("end");
      console.log("work ended");
    } catch (error) { console.log("work failed: " + error.message); }
  }
}

export class Child extends Base {
  put(value) { this.add(value); return this.state(); }
  later(ms) { this.ctx.waitUntil(this.work(ms)); }
}

export class Room extends Base {
  constructor(ctx, env) {
    super(ctx, env);
    const slow = ctx.storage.kv.get("slow");
    if (slow) ctx.blockConcurrencyWhile(() => wait(slow));
  }
  loaded() {
    return this.env.LOADER.get("loaded", () => ({
      compatibilityDate: "2026-01-01", mainModule: "loaded.js", modules: { "loaded.js": LOADED },
    }));
  }
  inner() {
    return this.ctx.facets.get("inner", () => ({ class: this.loaded().getDurableObjectClass("Inner") }));
  }
  child() { return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child })); }
  async alarm() { console.log("rang for " + this.me); this.add("alarm"); }
  async fetch(request) {
    const url = new URL(request.url);
    const ms = Number(url.searchParams.get("ms"));
    const value = url.searchParams.get("value");
    switch (url.pathname.split("/")[2]) {
      case "put": this.add(value); return Response.json({ me: this.me, n: this.rows().length });
      case "all": return Response.json(this.rows());
      case "slow": this.ctx.storage.kv.put("slow", ms); break;
      case "arm": await this.ctx.storage.setAlarm(Date.now() + ms); break;
      // It repeats until the instance ends.
      // One timer after the other, each new.
      case "chain": { const next = () => setTimeout(next, ms); next(); break; }
      case "interval": setInterval(() => console.log("tick of " + this.me), ms); break;
      case "interval-fetch":
        setInterval(() => fetch(`${url.origin}/worker?ms=0`).then((reply) => reply.text()), ms);
        break;
      // Work that only an event of another object resumes.
      case "park": (async () => {
        this.add("begin");
        await new Promise((resolve) => { shared[value] = resolve; });
        console.log("resumed " + value);
        for (const [kind, act] of Object.entries({
          sql: () => this.add("late"),
          kv: () => this.ctx.storage.put("late", 1),
          sync: () => this.ctx.storage.transactionSync(() => this.add("late")),
          alarm: () => this.ctx.storage.setAlarm(Date.now()),
          socket: () => this.ctx.getWebSockets().forEach((socket) => socket.send("late")),
        })) {
          try { await act(); console.log(`late ${kind} of ${value}`); } catch {}
        }
        fetch(`${url.origin}/late-${value}/put?value=late`);
        setTimeout(() => console.log("late timer of " + value), 10);
      })(); break;
      case "stop": this.ctx.abort(new Error("stopped by the test"));
      case "reset":
        await this.ctx.blockConcurrencyWhile(() => { throw new Error("stopped by the test"); });
      case "resume": shared[value](); await wait(200); break;
      case "awaited-fetch": await (await fetch(`${url.origin}/worker?ms=${ms}`)).text(); break;
      case "wait-until": this.ctx.waitUntil(this.work(ms)); break;
      case "unawaited": this.work(ms); break;
      case "timer":
        this.add("begin");
        setTimeout(() => {
          try { this.add("end"); console.log("work ended"); }
          catch (error) { console.log("work failed: " + error.message); }
        }, ms);
        break;
      case "fetch":
        this.add("begin");
        fetch(`${url.origin}/worker?ms=${ms}`).then((reply) => reply.text())
          .then((text) => { this.add("end"); console.log("work ended " + text); })
          .catch((error) => console.log("work failed: " + error.message));
        break;
      case "stream": {
        const body = new ReadableStream({ start: async (controller) => {
          for (let i = 0; i < 10; i++) {
            controller.enqueue(new TextEncoder().encode(`${i},`));
            await wait(ms / 10);
          }
          this.add("end");
          controller.close();
        } });
        return new Response(body);
      }
      // The answer is larger than the buffers on its way, so the object waits for
      // a client that reads slowly.
      case "large": {
        const chunk = new Uint8Array(256 * 1024).fill(97);
        let left = 128;
        return new Response(new ReadableStream({ pull: (controller) => {
          if (left-- > 0) return controller.enqueue(chunk);
          this.add("end");
          controller.close();
        } }));
      }
      case "abort":
        await this.ctx.storage.transaction(async () => {
          this.add("undone");
          this.ctx.abort(new Error("aborted"));
        });
        break;
      case "transaction":
        this.ctx.waitUntil(this.ctx.storage.transaction(async () => {
          this.add("begin");
          await wait(ms);
          this.add("end");
        }).then(() => console.log("work ended"),
          (error) => console.log("work failed: " + error.message)));
        break;
      case "child-put": return Response.json(await this.child().put(value));
      case "child-later": await this.child().later(ms); break;
      case "loaded-timer":
      case "loaded-wait-until":
        await (await this.loaded().getEntrypoint().fetch(request.url)).text();
        break;
      case "inner-later": await this.inner().later(request.url); break;
      case "inner-kept": return Response.json(await this.inner().kept());
      case "dial": {
        const reply = await fetch(value, { headers: { Upgrade: "websocket" } });
        this.dialed = reply.webSocket;
        this.dialed.accept();
        break;
      }
      case "accept": {
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        server.addEventListener("message", (event) => server.send(this.me + " " + event.data));
        return new Response(null, { status: 101, webSocket: client });
      }
      case "hibernate": {
        const [client, server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server, ["tag"]);
        server.serializeAttachment({ value });
        this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
        return new Response(null, { status: 101, webSocket: client });
      }
    }
    return Response.json(this.state());
  }
  webSocketMessage(socket, message) {
    this.add(message);
    socket.send(JSON.stringify({
      message, me: this.me, attachment: socket.deserializeAttachment(),
      sockets: this.ctx.getWebSockets("tag").length,
      auto: this.ctx.getWebSocketAutoResponse()?.request,
    }));
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const name = url.pathname.split("/")[1];
    if (name === "worker") {
      await wait(Number(url.searchParams.get("ms")));
      return new Response("slept");
    }
    return env.ROOM.getByName(name).fetch(request);
  },
};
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

#[derive(serde::Deserialize, Debug)]
struct State {
    births: usize,
    me: String,
    rows: Vec<String>,
}

struct Node {
    child: Child,
    address: String,
    internal: String,
    log: Arc<Mutex<String>>,
    client: reqwest::Client,
    root: tempfile::TempDir,
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

impl Node {
    /// A node whose objects sleep after a second.
    async fn start(env: &[(&str, &str)]) -> Self {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root.path())
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env(
                "CELLD_INTERNAL_DEV_STORE",
                root.path().join("objects.sqlite3"),
            )
            .env("CELLD_WATCH", root.path().join("node"))
            .env("CELLD_NODE", "node")
            .env("RUST_LOG", "info")
            // Only the idle time may take an object out of memory.
            .env("CELLD_MAX_RSS_MB", "0")
            .env("CELLD_IDLE_EVICT_S", "1")
            // The lease outlives a slow bucket.
            .env("CELLD_TTL_MS", "60000")
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let (address, internal) = loop {
            sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            let after = |prefix| {
                let line = log.lines().find_map(|line| line.strip_prefix(prefix))?;
                Some(line.split_whitespace().next()?.to_owned())
            };
            if let (Some(address), Some(internal)) = (
                after("celld listening on "),
                after("celld internal listening on "),
            ) {
                break (address, internal);
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let client = reqwest::Client::builder().no_proxy();
        let client = client.timeout(Duration::from_secs(60)).build().unwrap();
        let node = Self {
            child,
            address,
            internal,
            log,
            client,
            root,
        };
        while node.get(".well-known/celld/health").await.0 != 200 {
            sleep(Duration::from_millis(50)).await;
        }
        node
    }

    async fn get(&self, path: &str) -> (u16, String) {
        self.ask(&self.address, path).await
    }

    async fn ask(&self, address: &str, path: &str) -> (u16, String) {
        let url = format!("http://{address}/{path}");
        match self.client.get(url).send().await {
            Ok(reply) => (
                reply.status().as_u16(),
                reply.text().await.unwrap_or_else(|error| error.to_string()),
            ),
            Err(error) => (0, format!("{error:?}")),
        }
    }

    async fn json<T: serde::de::DeserializeOwned>(&self, path: &str) -> T {
        let (status, body) = self.get(path).await;
        assert_eq!(status, 200, "{path}: {body}\n{}", self.log());
        serde_json::from_str(&body).unwrap_or_else(|error| panic!("{path}: {error}: {body}"))
    }

    async fn state(&self, name: &str) -> State {
        self.json(&format!("{name}/state")).await
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    /// How often `text` is in the log.
    fn logged(&self, text: &str) -> usize {
        self.log.lock().unwrap().matches(text).count()
    }

    async fn node_state(&self) -> serde_json::Value {
        serde_json::from_str(&self.ask(&self.internal, "state").await.1).unwrap()
    }

    /// The objects in memory.
    async fn awake(&self) -> usize {
        self.node_state().await["occupied"].as_u64().unwrap() as usize
    }

    /// Wait until no object is in memory, and say how long that took.
    async fn all_asleep(&self) -> Duration {
        let started = Instant::now();
        while self.awake().await > 0 {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{} objects do not sleep\n{}",
                self.awake().await,
                self.log()
            );
            sleep(Duration::from_millis(20)).await;
        }
        started.elapsed()
    }

    /// Every write to the bucket waits as long as `work` runs.
    async fn with_slow_bucket<T>(&self, work: impl std::future::Future<Output = T>) -> T {
        let bucket = rusqlite::Connection::open(self.root.path().join("objects.sqlite3")).unwrap();
        bucket.busy_timeout(Duration::from_secs(20)).unwrap();
        bucket.execute_batch("BEGIN IMMEDIATE").unwrap();
        let result = work.await;
        bucket.execute_batch("ROLLBACK").unwrap();
        result
    }

    async fn socket(&self, path: &str) -> ws_client::Connection {
        ws_client::connect(&format!("ws://{}/{path}", self.address), Default::default())
            .await
            .unwrap_or_else(|error| panic!("{path}: {error}\n{}", self.log()))
    }
}

/// Send a text and give the answer.
async fn say(socket: &mut ws_client::Connection, text: &str) -> String {
    send(socket, text).await;
    hear(socket).await
}

async fn send(socket: &mut ws_client::Connection, text: &str) {
    let frame = Frame::text(Payload::Borrowed(text.as_bytes()));
    socket.socket.write_frame(frame).await.unwrap();
}

async fn hear(socket: &mut ws_client::Connection) -> String {
    let frame = timeout(Duration::from_secs(20), socket.socket.read_frame());
    let frame = frame.await.expect("no answer").unwrap();
    assert_eq!(frame.opcode, OpCode::Text, "{:?}", frame.payload);
    String::from_utf8(frame.payload.to_vec()).unwrap()
}

#[derive(serde::Deserialize, Debug)]
struct Heard {
    message: String,
    me: String,
    attachment: serde_json::Value,
    sockets: usize,
    auto: Option<String>,
}

const ROUNDS: usize = 5;

/// Long enough for an object to fall asleep on a machine that other tests load. The idle
/// time, the sample and the stop take some two seconds without a load.
const ASLEEP: Duration = Duration::from_secs(6);

/// Work of four seconds has ended by then, also with such a load.
const WORK_IS_OVER: Duration = Duration::from_secs(10);

/// A sleep does not wait for the work that goes on after an answer, and cuts it.
const CUT_WORK: (&str, &str) = ("CELLD_PENDING_IO_HOLD_S", "0");

/// Start work of four seconds in many objects, ask them nothing until it is over, and
/// give those whose work was cut.
async fn cut_background_work(node: &Node) -> Vec<String> {
    let kinds = ["wait-until", "unawaited", "timer", "fetch", "transaction"];
    let outcomes = (0..ROUNDS).flat_map(|round| {
        kinds.map(|kind| async move {
            let name = format!("{kind}-{round}");
            node.json::<State>(&format!("{name}/{kind}?ms=4000")).await;
            sleep(WORK_IS_OVER).await;
            let rows = node.state(&name).await.rows;
            (rows != ["begin", "end"]).then(|| format!("{name}: {rows:?}"))
        })
    });
    join_all(outcomes).await.into_iter().flatten().collect()
}

/// The same for facets, of a class of the application and of a loaded Worker.
async fn cut_work_of_facets(node: &Node) -> Vec<String> {
    let outcomes = (0..ROUNDS).map(|round| async move {
        let (own, loaded) = (format!("own-{round}"), format!("loaded-{round}"));
        node.json::<State>(&format!("{own}/child-later?ms=4000"))
            .await;
        let path = format!("{loaded}/inner-later?ms=4000&tell=told-{round}");
        node.json::<State>(&path).await;
        sleep(WORK_IS_OVER).await;
        let state: State = node.json(&format!("{own}/child-put?value=x")).await;
        let kept: usize = node.json(&format!("{loaded}/inner-kept")).await;
        (state.rows != ["begin", "end", "x"] || kept != 1)
            .then(|| format!("{round}: own {:?}, loaded {kept} of 1", state.rows))
    });
    join_all(outcomes).await.into_iter().flatten().collect()
}

/// Work that the application starts and does not wait for, longer than the idle time.
#[test]
fn background_work_outlasts_the_idle_time() {
    run(async {
        let node = Node::start(&[]).await;
        let cut = cut_background_work(&node).await;
        assert!(cut.is_empty(), "{} cut: {cut:#?}", cut.len());
    });
}

#[test]
fn background_work_of_a_facet_outlasts_the_idle_time() {
    run(async {
        let node = Node::start(&[]).await;
        let cut = cut_work_of_facets(&node).await;
        assert!(cut.is_empty(), "{} cut: {cut:#?}", cut.len());
    });
}

/// The two tests above say something about sleep only if the same work ends in an
/// object that stays awake.
#[test]
fn background_work_ends_in_an_object_that_stays_awake() {
    run(async {
        let node = Node::start(&[("CELLD_IDLE_EVICT_S", "1000")]).await;
        let (cut, facets) = tokio::join!(cut_background_work(&node), cut_work_of_facets(&node));
        assert!(cut.is_empty() && facets.is_empty(), "{cut:#?} {facets:#?}");
    });
}

/// Each operation keeps its object for a limited time from its own start. The rounds of
/// a `setInterval` are one operation.
#[test]
fn background_work_keeps_an_object_only_for_its_limit() {
    run(async {
        let node = Node::start(&[("CELLD_PENDING_IO_HOLD_S", "12")]).await;
        let node = &node;
        let kinds = [
            "timer?ms=90000",
            "interval?ms=300",
            "fetch?ms=90000",
            "chain?ms=300",
        ];
        join_all((0..ROUNDS).flat_map(|round| {
            kinds.map(|kind| async move {
                node.json::<State>(&format!("{kind}-{round}/{kind}").replacen("?", "-", 1))
                    .await;
            })
        }))
        .await;
        sleep(ASLEEP).await;
        assert_eq!(node.awake().await, kinds.len() * ROUNDS, "before the limit");
        // Each link of the chain is an operation of its own.
        let started = Instant::now();
        while node.awake().await > ROUNDS {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{}",
                node.awake().await
            );
            sleep(Duration::from_millis(100)).await;
        }
        sleep(ASLEEP).await;
        assert_eq!(node.awake().await, ROUNDS, "the chains");
    });
}

/// A timer that repeats ends with its instance, or keeps the instance awake.
#[test]
fn a_repeating_timer_does_not_outlive_its_instance() {
    run(async {
        let node = Node::start(&[CUT_WORK]).await;
        let node = &node;
        let mut ended = Vec::new();
        for _ in 0..ROUNDS {
            let state: State = node.json("timer/interval?ms=100").await;
            sleep(ASLEEP).await;
            if node.awake().await == 0 {
                ended.push(state.me);
            }
        }
        let ticks = || ended.iter().map(|me| node.logged(&format!("tick of {me}")));
        let before: Vec<_> = ticks().collect();
        sleep(Duration::from_secs(2)).await;
        let after = ticks().zip(before).map(|(now, before)| now - before);
        let after: Vec<_> = after.collect();
        assert!(
            after.iter().all(|ticks| *ticks == 0),
            "ticks of ended instances in 2 s: {after:?}"
        );
    });
}

/// The timer of an instance that has ended does not wake the object. It would sleep, wake
/// and sleep again without end, and each wake costs requests to the bucket.
#[test]
fn a_repeating_fetch_does_not_wake_an_object_that_sleeps() {
    run(async {
        let node = Node::start(&[CUT_WORK]).await;
        let node = &node;
        join_all((0..ROUNDS).map(|object| async move {
            node.json::<State>(&format!("beat-{object}/interval-fetch?ms=3000"))
                .await;
        }))
        .await;
        sleep(Duration::from_millis(2500)).await;
        let wakes = async || node.node_state().await["publishes"].as_u64().unwrap();
        let writes = || {
            let bucket = rusqlite::Connection::open(node.root.path().join("objects.sqlite3"));
            let sql = "SELECT next_etag FROM store_sequence";
            bucket
                .unwrap()
                .query_row(sql, [], |row| row.get::<_, u64>(0))
                .unwrap()
        };
        let (woken, written) = (wakes().await, writes());
        sleep(Duration::from_secs(15)).await;
        let (woken, written) = (wakes().await - woken, writes() - written);
        assert_eq!(
            woken, 0,
            "{ROUNDS} objects woke {woken} times in 15 s without a request, with {written} \
             writes to the bucket"
        );
    });
}

/// A loaded Worker is no part of the object: its `waitUntil` ends, whether or not the
/// object that loaded it sleeps.
#[test]
fn background_work_of_a_loaded_worker_outlasts_the_sleep_of_its_object() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        join_all((0..ROUNDS).map(|round| async move {
            let path = format!("loader-{round}/loaded-wait-until?ms=4000&tell=told-{round}");
            let first = node.json::<State>(&path).await;
            sleep(WORK_IS_OVER).await;
            let told = node.state(&format!("told-{round}")).await.rows;
            assert_eq!(told, ["end"], "{round}: {}", node.log());
            let next = node.state(&format!("loader-{round}")).await;
            assert_ne!(first.me, next.me, "the object did not sleep");
        }))
        .await;
    });
}

/// The instance that a sleep has ended must not write any more. The next instance
/// has the same database.
#[test]
fn an_instance_that_slept_writes_nothing_more() {
    run(async {
        let node = Node::start(&[CUT_WORK]).await;
        let node = &node;
        let outcomes = (0..ROUNDS).map(|round| async move {
            let name = format!("old-{round}");
            let first = node
                .json::<State>(&format!("{name}/wait-until?ms=10000"))
                .await;
            sleep(ASLEEP).await;
            // The next instance is there when the work of the first one ends.
            let next = node.state(&name).await;
            // A node that keeps the object awake for its work has nothing to show here.
            if first.me == next.me {
                return None;
            }
            sleep(Duration::from_millis(6000)).await;
            let rows = node
                .json::<Vec<serde_json::Value>>(&format!("{name}/all"))
                .await;
            let late = |row: &&serde_json::Value| row["value"] == "end" && row["me"] == *first.me;
            rows.iter().any(|row| late(&row)).then_some(name)
        });
        let late: Vec<_> = join_all(outcomes).await.into_iter().flatten().collect();
        assert!(
            late.is_empty(),
            "written by an instance that had ended: {late:?}"
        );
    });
}

/// An instance that `ctx.abort()` or a failed critical section ends has no work left
/// either, and a request that it was still answering hears why.
#[test]
fn an_instance_that_was_reset_does_nothing_more() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        join_all(["stop", "reset"].map(|end| async move {
            let first: State = node.json(&format!("{end}/interval?ms=50")).await;
            let ticks = || node.logged(&format!("tick of {}", first.me));
            let path = format!("{end}/awaited-fetch?ms=15000");
            let running = node.get(&path);
            let ended = async {
                sleep(Duration::from_millis(500)).await;
                // The interval runs before the end, or its silence afterwards says nothing.
                while ticks() <= 5 {
                    sleep(Duration::from_millis(50)).await;
                }
                let ended = node.get(&format!("{end}/{end}")).await;
                assert!(
                    ended.0 == 500 && ended.1.contains("stopped by the test"),
                    "{ended:?}"
                );
            };
            let started = Instant::now();
            let (cut, ()) = tokio::join!(running, ended);
            assert!(
                cut.0 == 500 && cut.1.contains("stopped by the test"),
                "{end}: {cut:?}"
            );
            assert!(
                started.elapsed() < Duration::from_secs(8),
                "{end}: it went on"
            );
            sleep(Duration::from_millis(300)).await;
            let before = ticks();
            sleep(Duration::from_millis(1000)).await;
            assert_eq!(ticks(), before, "{end}: the interval goes on");
            assert_ne!(node.state(end).await.me, first.me);
        }))
        .await;
    });
}

/// The same for code that an event of another object resumes, while the next instance is
/// there: it does not write, and neither calls nor sends anything.
#[test]
fn code_of_an_instance_that_slept_does_nothing_more() {
    run(async {
        // The objects sleep once. With an idle time of one second they slept again between
        // two steps on a busy machine, and their isolate, which has the parked code, ended.
        let node = Node::start(&[CUT_WORK, ("CELLD_IDLE_EVICT_S", "3")]).await;
        let node = &node;
        join_all((0..ROUNDS).map(|round| async move {
            let name = format!("parked-{round}");
            let mut socket = node.socket(&format!("{name}/hibernate?value=1")).await;
            node.json::<State>(&format!("{name}/park?value={round}"))
                .await;
            sleep(ASLEEP + Duration::from_secs(2)).await;
            let next = node.state(&name).await;
            assert_eq!(next.births, 2, "the object did not sleep");
            node.json::<State>(&format!("other-{round}/resume?value={round}"))
                .await;
            assert_eq!(node.logged(&format!("resumed {round}")), 1);
            // Nothing but the answer to this comes on the socket.
            let heard: Heard = serde_json::from_str(&say(&mut socket, "a").await).unwrap();
            assert_eq!(heard.me, next.me);
            assert_eq!(node.state(&name).await.rows, ["begin", "a"]);
            let called = node.state(&format!("late-{round}")).await;
            assert!(called.rows.is_empty(), "it called another object");
        }))
        .await;
        assert_eq!(node.logged("INFO cell_console: late "), 0, "{}", node.log());
    });
}

/// A transaction that is open when the object falls asleep is kept whole or not at all,
/// and does not hold up the next instance.
#[test]
fn a_transaction_that_a_sleep_cuts_leaves_no_part() {
    run(async {
        let node = Node::start(&[CUT_WORK]).await;
        let node = &node;
        let outcomes = (0..ROUNDS).map(|round| async move {
            let name = format!("cut-{round}");
            node.json::<State>(&format!("{name}/transaction?ms=15000"))
                .await;
            sleep(ASLEEP).await;
            let started = Instant::now();
            node.state(&name).await;
            let waited = started.elapsed();
            sleep(Duration::from_secs(11)).await;
            let rows = node.state(&name).await.rows;
            let whole = rows.is_empty() || rows == ["begin", "end"];
            (!whole || waited > Duration::from_secs(4))
                .then(|| format!("{name}: kept {rows:?}, the next request waited {waited:?}"))
        });
        let broken: Vec<_> = join_all(outcomes).await.into_iter().flatten().collect();
        assert!(broken.is_empty(), "{broken:#?}");
    });
}

/// `ctx.abort()` ends the callback of a transaction. What the next instance
/// acknowledges is still there after a sleep.
#[test]
fn writes_after_an_abort_in_a_transaction_outlast_a_sleep() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        let outcomes = (0..ROUNDS).map(|round| async move {
            let name = format!("abort-{round}");
            node.json::<serde_json::Value>(&format!("{name}/put?value=before"))
                .await;
            assert_eq!(node.get(&format!("{name}/abort")).await.0, 500);
            let put = node.get(&format!("{name}/put?value=after")).await;
            sleep(ASLEEP).await;
            let state = node.state(&name).await;
            let kept = state.rows == ["before", "after"];
            (put.0 != 200 || !kept).then(|| format!("{name}: put {put:?}, kept {:?}", state.rows))
        });
        let lost: Vec<_> = join_all(outcomes).await.into_iter().flatten().collect();
        assert!(lost.is_empty(), "{lost:#?}");
    });
}

/// An answer that is still on its way keeps the object awake, both while the object
/// makes it and while the client is slow to read it.
#[test]
fn a_slow_answer_outlasts_the_idle_time() {
    use futures_util::StreamExt as _;
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        join_all((0..ROUNDS).map(|round| async move {
            let made = format!("made-{round}");
            let (status, body) = node.get(&format!("{made}/stream?ms=4000")).await;
            assert_eq!((status, body.as_str()), (200, "0,1,2,3,4,5,6,7,8,9,"));
            let state = node.state(&made).await;
            assert_eq!((state.births, state.rows), (1, vec!["end".to_owned()]));

            // The object waits for somebody else.
            let waits = format!("waits-{round}/awaited-fetch?ms=4000");
            assert_eq!(node.json::<State>(&waits).await.births, 1);

            let read = format!("read-{round}");
            let url = format!("http://{}/{read}/large", node.address);
            let mut body = node.client.get(url).send().await.unwrap().bytes_stream();
            let mut bytes = body.next().await.unwrap().unwrap().len();
            sleep(Duration::from_secs(4)).await;
            while let Some(part) = body.next().await {
                bytes += part.unwrap().len();
            }
            assert_eq!(bytes, 128 * 256 * 1024);
            let state = node.state(&read).await;
            assert_eq!((state.births, state.rows), (1, vec!["end".to_owned()]));
        }))
        .await;
        // They were awake for the answers alone.
        node.all_asleep().await;
    });
}

/// Requests of many clients that come at every moment of falling asleep and of waking
/// up. Each write is done once and in order, by one instance after the other.
async fn knock(node: &Node, objects: usize, rounds: usize) {
    join_all((0..objects).map(|object| async move {
        let name = format!("room-{object}");
        for round in 0..rounds {
            let reply: serde_json::Value = node.json(&format!("{name}/put?value={round}")).await;
            assert_eq!(reply["n"], round + 1, "{name}");
            // From 0.9 to 2.5 seconds, each object at other moments.
            let step = (object * rounds + round * 7) % (objects * 2);
            sleep(Duration::from_millis(
                (900 + step * 1600 / (objects * 2)) as u64,
            ))
            .await;
        }
    }))
    .await;
    let mut births = 0;
    for object in 0..objects {
        let name = format!("room-{object}");
        births += node.state(&name).await.births;
        let rows: Vec<BTreeMap<String, String>> = node.json(&format!("{name}/all")).await;
        let values: Vec<_> = rows.iter().map(|row| row["value"].clone()).collect();
        let expected: Vec<_> = (0..rounds).map(|round| round.to_string()).collect();
        assert_eq!(values, expected, "{name}");
        // An instance that has been replaced does not come back.
        let mut instances: Vec<_> = rows.iter().map(|row| &row["me"]).collect();
        instances.dedup();
        let changes = instances.len();
        instances.sort();
        instances.dedup();
        assert_eq!(
            instances.len(),
            changes,
            "{name}: two instances at a time: {rows:?}"
        );
    }
    eprintln!(
        "{} requests, {births} instances of {objects} objects, {} stops taken back",
        objects * rounds,
        node.logged("eviction_abandon_requested"),
    );
    assert!(births > objects * 3, "they hardly slept: {births}");
}

#[test]
fn requests_at_every_moment_of_a_sleep_are_answered_once() {
    run(async {
        let node = Node::start(&[]).await;
        knock(&node, 40, 20).await;
    });
}

/// The same with a bucket that stands still now and then, so that the last proof, the
/// stop and the claim of the next instance take long enough to be met.
#[test]
fn requests_at_every_moment_of_a_slow_sleep_are_answered_once() {
    run(async {
        // The slow bucket is a lock on the file that all these writes need, and it gives
        // no turns. On a busy machine one of them came to the limit of an operation, or to
        // that of a proof.
        let env = [
            ("CELLD_OPERATION_DEADLINE_MS", "45000"),
            ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "60"),
        ];
        let node = Node::start(&env).await;
        let pauses = async {
            loop {
                node.with_slow_bucket(sleep(Duration::from_millis(700)))
                    .await;
                sleep(Duration::from_millis(400)).await;
            }
        };
        celld::asyncrt::select! {
            _ = knock(&node, 40, 15) => {},
            () = pauses => {},
        }
        assert!(
            node.logged("eviction_abandon_requested") > 0,
            "no stop was met"
        );
    });
}

/// A wake that takes longer than the idle time, for a slow bucket or a slow
/// constructor. All that waited are answered by one instance, which does not sleep
/// before that.
#[test]
fn a_wake_slower_than_the_idle_time_serves_all_that_wait() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        for name in ["bucket", "constructor"] {
            node.state(name).await;
        }
        node.json::<State>("constructor/slow?ms=3000").await;
        for round in 0..ROUNDS {
            node.all_asleep().await;
            let ask = |name: &'static str| {
                join_all((0..5).map(move |client| async move {
                    sleep(Duration::from_millis(client * 500)).await;
                    node.state(name).await
                }))
            };
            let started = Instant::now();
            let slow = node.with_slow_bucket(sleep(Duration::from_millis(3000)));
            let (bucket, constructor, ()) = tokio::join!(ask("bucket"), ask("constructor"), slow);
            assert!(started.elapsed() > Duration::from_secs(3));
            for states in [bucket, constructor] {
                let instances: Vec<_> = states
                    .iter()
                    .map(|state| (state.births, &state.me))
                    .collect();
                assert!(
                    instances
                        .iter()
                        .all(|one| *one == (round + 2, &states[0].me)),
                    "round {round}: {instances:?}"
                );
            }
        }
    });
}

/// Many objects wake at once, one at a time, and the last one waits for longer than the
/// idle time.
#[test]
fn a_queue_of_wakes_longer_than_the_idle_time_serves_all() {
    const OBJECTS: usize = 30;
    run(async {
        let node = Node::start(&[("CELLD_ACTIVATIONS", "1")]).await;
        let node = &node;
        let ask =
            || {
                join_all((0..OBJECTS).map(|object| async move {
                    node.state(&format!("queue-{object}")).await.births
                }))
            };
        ask().await;
        for round in 0..ROUNDS {
            node.all_asleep().await;
            let slow = node.with_slow_bucket(sleep(Duration::from_millis(2500)));
            let (births, ()) = tokio::join!(ask(), slow);
            assert_eq!(births, [round + 2; OBJECTS], "round {round}");
        }
    });
}

/// The times of a real node: objects sleep after 10 seconds, and a wake takes 12.
#[test]
fn a_wake_of_twelve_seconds_with_an_idle_time_of_ten() {
    run(async {
        let node = Node::start(&[("CELLD_IDLE_EVICT_S", "10")]).await;
        let node = &node;
        node.state("bucket").await;
        node.all_asleep().await;
        let ask = join_all((0..5).map(|client| async move {
            sleep(Duration::from_secs(client * 2)).await;
            node.state("bucket").await
        }));
        let (states, ()) = tokio::join!(ask, node.with_slow_bucket(sleep(Duration::from_secs(12))));
        assert!(states.iter().all(|state| state.births == 2), "{states:?}");
        sleep(Duration::from_secs(5)).await;
        assert_eq!(node.awake().await, 1, "it slept before its time");
        assert_eq!(node.state("bucket").await.births, 2);
    });
}

/// A hibernatable socket does not keep its object awake. A message wakes it, and the
/// attachment, the tag and the automatic answer are still there.
#[test]
fn a_hibernatable_socket_outlasts_its_object() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        join_all((0..ROUNDS).map(|object| async move {
            let mut socket = node
                .socket(&format!("socket-{object}/hibernate?value={object}"))
                .await;
            let mut last = String::new();
            for round in 0..4 {
                sleep(ASLEEP).await;
                assert_eq!(say(&mut socket, "ping").await, "pong");
                // Three at once: the first one wakes the object.
                for part in 0..3 {
                    send(&mut socket, &format!("{round}.{part}")).await;
                }
                let mut instances = Vec::new();
                for part in 0..3 {
                    let heard: Heard = serde_json::from_str(&hear(&mut socket).await).unwrap();
                    assert_eq!(heard.message, format!("{round}.{part}"));
                    assert_eq!(heard.attachment["value"], object.to_string());
                    assert_eq!((heard.sockets, heard.auto.as_deref()), (1, Some("ping")));
                    instances.push(heard.me);
                }
                assert!(
                    instances.iter().all(|me| *me == instances[0]),
                    "{instances:?}"
                );
                assert_ne!(instances[0], last, "the object did not sleep");
                last = instances.remove(0);
            }
            let state = node.state(&format!("socket-{object}")).await;
            // The automatic answers woke nobody.
            assert_eq!((state.births, state.rows.len()), (5, 12), "{state:?}");
        }))
        .await;
    });
}

/// Messages at every moment of falling asleep and of waking up, with a slow bucket.
#[test]
fn messages_at_every_moment_of_a_sleep_are_answered_once() {
    run(async {
        const OBJECTS: usize = 30;
        const MESSAGES: usize = 15;
        let node = Node::start(&[]).await;
        let node = &node;
        let talk = join_all((0..OBJECTS).map(|object| async move {
            let name = format!("talk-{object}");
            let mut socket = node.socket(&format!("{name}/hibernate?value=1")).await;
            for message in 0..MESSAGES {
                let step = (object * MESSAGES + message * 7) % (OBJECTS * 2);
                sleep(Duration::from_millis(
                    (900 + step * 1600 / (OBJECTS * 2)) as u64,
                ))
                .await;
                let heard: Heard =
                    serde_json::from_str(&say(&mut socket, &message.to_string()).await).unwrap();
                assert_eq!(heard.message, message.to_string());
            }
            let state = node.state(&name).await;
            let expected: Vec<_> = (0..MESSAGES).map(|message| message.to_string()).collect();
            assert_eq!(state.rows, expected, "{name}");
            state.births
        }));
        let pauses = async {
            loop {
                node.with_slow_bucket(sleep(Duration::from_millis(500)))
                    .await;
                sleep(Duration::from_millis(500)).await;
            }
        };
        let births: usize = celld::asyncrt::select! {
            births = talk => births.into_iter().sum(),
            () = pauses => unreachable!(),
        };
        eprintln!("{} messages, {births} instances", OBJECTS * MESSAGES);
        assert!(births > OBJECTS * 3, "they hardly slept: {births}");
    });
}

/// A socket that the object accepted for itself, or that it opened, lives in its
/// memory. It keeps the object awake until it closes.
#[test]
fn an_ordinary_socket_keeps_its_object_awake() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        join_all((0..ROUNDS).map(|object| async move {
            let accepts = format!("accepts-{object}");
            let mut socket = node.socket(&format!("{accepts}/accept")).await;
            let me = say(&mut socket, "a").await;
            let far = format!("http://{}/far-{object}/accept", node.address);
            let dials = format!("dials-{object}");
            node.json::<State>(&format!("{dials}/dial?value={far}"))
                .await;
            sleep(ASLEEP).await;
            assert_eq!(say(&mut socket, "a").await, me);
            assert_eq!(node.state(&accepts).await.births, 1);
            assert_eq!(node.state(&dials).await.births, 1);
            assert_eq!(node.state(&format!("far-{object}")).await.births, 1);
            let close = Frame::close(1000, b"");
            socket.socket.write_frame(close).await.unwrap();
            sleep(ASLEEP).await;
            assert_eq!(
                node.state(&accepts).await.births,
                2,
                "it did not sleep after the close"
            );
        }))
        .await;
    });
}

/// A facet sleeps with its object and has its rows after that.
#[test]
fn a_facet_sleeps_and_wakes_with_its_object() {
    run(async {
        let node = Node::start(&[]).await;
        let node = &node;
        join_all((0..10).map(|object| async move {
            let name = format!("parent-{object}");
            for round in 1..=5 {
                let child: State = node.json(&format!("{name}/child-put?value={round}")).await;
                let expected: Vec<_> = (1..=round).map(|value| value.to_string()).collect();
                assert_eq!((child.births, child.rows), (round, expected), "{name}");
                sleep(ASLEEP).await;
            }
        }))
        .await;
    });
}

/// With the default window an alarm within the hour keeps its object awake. With a
/// small one the object sleeps, and the alarm wakes it once.
///
/// To set an alarm waits for the bucket, some seconds when the disk is busy with other
/// tests. So nothing here counts on a time from then to the alarm: an object whose alarm
/// has rung sleeps in any window.
#[test]
fn an_alarm_that_an_object_set_wakes_it() {
    const OBJECTS: usize = 20;
    run(async {
        let names = || (0..OBJECTS).map(|object| format!("alarm-{object}"));
        let arm = async |node: &Node, ms: u64| {
            join_all(names().map(|name| async move {
                node.json::<State>(&format!("{name}/arm?ms={ms}")).await;
            }))
            .await;
        };
        // The log says what took an object out of memory, or woke it.
        let node = Node::start(&[("CELLD_ALARM_RESIDENT_MS", "3600000")]).await;
        arm(&node, 600_000).await;
        sleep(ASLEEP).await;
        let awake = node.awake().await;
        assert_eq!(awake, OBJECTS, "with the window\n{}", node.log());

        let node = Node::start(&[("CELLD_ALARM_RESIDENT_MS", "1000")]).await;
        arm(&node, 25_000).await;
        node.all_asleep().await;
        assert_eq!(node.logged("rang for "), 0, "too late\n{}", node.log());
        let started = Instant::now();
        while node.logged("rang for ") < OBJECTS {
            let waited = started.elapsed();
            assert!(waited < Duration::from_secs(60), "{}", node.log());
            sleep(Duration::from_millis(100)).await;
        }
        for name in names() {
            let state = node.state(&name).await;
            assert_eq!(state.rows, ["alarm"], "{name}\n{}", node.log());
            assert!(state.births >= 2, "{name} did not sleep\n{}", node.log());
        }
    });
}

/// An alarm that comes due at any moment of falling asleep, with a slow bucket.
#[test]
fn an_alarm_that_an_object_set_rings_once_at_every_moment_of_a_sleep() {
    const OBJECTS: usize = 60;
    run(async {
        // The test asks how often an alarm rings, and not how long a write may wait. On a
        // busy disk one of the 60 waited for more than the usual ten seconds.
        let env = [
            ("CELLD_ALARM_RESIDENT_MS", "100"),
            ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "60"),
        ];
        let node = Node::start(&env).await;
        let node = &node;
        let ring = async {
            for round in 1..=ROUNDS {
                let arm = (0..OBJECTS).map(|object| async move {
                    let ms = 1000 + object * 50;
                    node.json::<State>(&format!("alarm-{object}/arm?ms={ms}"))
                        .await;
                });
                join_all(arm).await;
                sleep(Duration::from_millis(7000)).await;
                for object in 0..OBJECTS {
                    let rows = node.state(&format!("alarm-{object}")).await.rows;
                    assert_eq!(
                        rows.len(),
                        round,
                        "alarm-{object}: {rows:?}\n{}",
                        node.log()
                    );
                }
            }
            node.state("alarm-0").await.births
        };
        let pauses = async {
            loop {
                node.with_slow_bucket(sleep(Duration::from_millis(600)))
                    .await;
                sleep(Duration::from_millis(300)).await;
            }
        };
        let births = celld::asyncrt::select! {
            births = ring => births,
            () = pauses => unreachable!(),
        };
        assert!(births > ROUNDS, "it hardly slept: {births}");
    });
}

/// An alarm is an event like a request, so the idle time of ten seconds begins again
/// after it. Gives how many of the objects are awake four seconds after their alarm.
async fn awake_after_an_alarm(window: &str) -> usize {
    let env = [
        ("CELLD_IDLE_EVICT_S", "10"),
        ("CELLD_ALARM_RESIDENT_MS", window),
    ];
    let node = Node::start(&env).await;
    let node = &node;
    join_all((0..ROUNDS).map(|object| async move {
        let arm = format!("rings-{object}/arm?ms=16000");
        node.json::<State>(&arm).await;
    }))
    .await;
    sleep(Duration::from_secs(16 + 4)).await;
    let awake = node.awake().await;
    node.all_asleep().await;
    for object in 0..ROUNDS {
        let state = node.state(&format!("rings-{object}")).await;
        assert_eq!(state.rows, ["alarm"], "rings-{object}");
    }
    awake
}

#[test]
fn the_idle_time_begins_again_after_an_alarm_in_memory() {
    run(async { assert_eq!(awake_after_an_alarm("3600000").await, ROUNDS) });
}

#[test]
fn the_idle_time_begins_again_after_an_alarm_that_woke_the_object() {
    run(async { assert_eq!(awake_after_an_alarm("500").await, ROUNDS) });
}

/// On Cloudflare an alarm in the near future does not keep an object in memory.
#[test]
#[ignore = "differs from Cloudflare: CELLD_ALARM_RESIDENT_MS keeps an object with an alarm in the next hour"]
fn an_alarm_in_the_near_future_does_not_keep_its_object_awake() {
    run(async {
        let node = Node::start(&[]).await;
        for object in 0..ROUNDS {
            let arm = format!("later-{object}/arm?ms=60000");
            node.json::<State>(&arm).await;
        }
        sleep(Duration::from_secs(6)).await;
        assert_eq!(node.awake().await, 0, "objects in memory");
    });
}

/// On Cloudflare a socket of `accept()` prevents the hibernation, and after 70 to 140
/// seconds without an event the object leaves memory nevertheless.
#[test]
#[ignore = "differs from Cloudflare: an idle socket of accept() keeps its object without end"]
fn an_idle_ordinary_socket_does_not_keep_its_object_for_ever() {
    run(async {
        let node = Node::start(&[]).await;
        let mut sockets = Vec::new();
        for object in 0..ROUNDS {
            let mut socket = node.socket(&format!("idle-{object}/accept")).await;
            say(&mut socket, "a").await;
            sockets.push(socket);
        }
        sleep(Duration::from_secs(150)).await;
        assert_eq!(node.awake().await, 0, "objects in memory");
    });
}

/// What a node holds after its objects slept and woke `rounds` times.
#[derive(Debug)]
struct Held {
    heap_mib: f64,
    descriptors: usize,
    threads: usize,
    files: usize,
}

fn files(directory: &Path) -> usize {
    let entries = std::fs::read_dir(directory).into_iter().flatten().flatten();
    entries
        .map(|entry| match entry.path() {
            path if path.is_dir() => files(&path),
            _ => 1,
        })
        .sum()
}

async fn held(node: &Node) -> Held {
    let lines = |program: &str, args: &[&str]| {
        let output = std::process::Command::new(program)
            .args(args)
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).lines().count()
    };
    let pid = node.child.id().unwrap().to_string();
    let state = node.node_state().await;
    Held {
        heap_mib: state["in_use_bytes"].as_f64().unwrap() / f64::from(1 << 20),
        // The image that runs the tests has no lsof.
        descriptors: if cfg!(target_os = "linux") {
            std::fs::read_dir(format!("/proc/{pid}/fd"))
                .unwrap()
                .count()
        } else {
            lines("lsof", &["-n", "-P", "-p", &pid])
        },
        threads: lines(
            "ps",
            &[
                if cfg!(target_os = "macos") {
                    "-M"
                } else {
                    "-T"
                },
                "-p",
                &pid,
            ],
        ),
        files: files(&node.root.path().join("node")),
    }
}

/// `SHORT_SLEEP_ROUNDS` makes it longer.
#[test]
fn objects_that_sleep_again_and_again_keep_their_rows_and_leave_nothing() {
    let rounds = std::env::var("SHORT_SLEEP_ROUNDS").map_or(20, |rounds| rounds.parse().unwrap());
    const OBJECTS: usize = 30;
    RUNTIME.block_on(async {
        let node = Node::start(&[]).await;
        let node = &node;
        let mut early = None;
        for round in 1..=rounds {
            join_all((0..OBJECTS).map(|object| async move {
                let put = format!("loop-{object}/put?value={round}");
                let reply: serde_json::Value = node.json(&put).await;
                assert_eq!(reply["n"], round, "loop-{object}");
            }))
            .await;
            node.all_asleep().await;
            if round == rounds / 2 || round == rounds {
                let now = held(node).await;
                eprintln!("round {round}: {now:?}");
                let Some(early) = early.replace(now) else {
                    continue;
                };
                // Threads that a busy machine made need a while to end again.
                let deadline = Instant::now() + Duration::from_secs(60);
                loop {
                    let later = held(node).await;
                    if later.descriptors <= early.descriptors + 10
                        && later.threads <= early.threads + 10
                        && later.files <= early.files + OBJECTS
                        && later.heap_mib < early.heap_mib + 20.0
                    {
                        break;
                    }
                    assert!(Instant::now() < deadline, "{early:?} {later:?}");
                    sleep(Duration::from_secs(2)).await;
                }
            }
        }
        for object in 0..OBJECTS {
            let state = node.state(&format!("loop-{object}")).await;
            let expected: Vec<_> = (1..=rounds).map(|round| round.to_string()).collect();
            assert_eq!(
                (state.births, state.rows),
                (rounds + 1, expected),
                "loop-{object}"
            );
        }
    });
}
