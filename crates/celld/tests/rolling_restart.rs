// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A rolling restart whose donor stops before the bucket has the last writes
//! of its cells.
//!
//! The follower acknowledged these writes, so they are in the node log of the
//! donor and nowhere under `cells/`. The donor cannot evict such a cell, and
//! its drain ends at the no-progress interval. The next owner must then
//! recover the log. It must not open the cell from an empty prefix.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::{deploy, ws_client};
use fastwebsockets::Frame;
use futures_util::StreamExt;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;

#[allow(dead_code)]
#[path = "support/counting_s3.rs"]
mod counting_s3;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

/// A stop retries each eviction until the process exits. Each cell is one more
/// chance that a retry falls between the end of the drain and the exit.
const CELLS: usize = 24;

/// The recovery of a log waits for the lease of its node, 10 seconds.
const RECOVERY_LIMIT: Duration = Duration::from_secs(60);

const CONFIG: &str = r#"{
  "name":"rolling", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "compatibility_flags":["enable_ctx_exports"],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const [, room] = url.pathname.split("/");
    const stub = env.ROOM.get(env.ROOM.idFromName(room));
    if (url.searchParams.has("unasked")) {
      ctx.waitUntil(stub.fetch(request).catch(() => {}));
      return new Response("sent");
    }
    if (url.searchParams.has("hold")) await new Promise(() => setTimeout(() => {}, 1e6));
    const caught = url.searchParams.get("caught");
    if (caught) {
      const value = url.searchParams.get("put");
      const call = url.searchParams.has("named") ? stub.add(value, true) : stub.fetch(request);
      const error = await call.then(() => null, (error) => error);
      if (caught === "again") throw error;
      if (caught === "copy") throw new Error(error.message);
      const said = [error.message, error.retryable, error.durableObjectReset];
      return Response.json(said, { status: 500, headers: { "x-celld-error": "stopped" } });
    }
    if (url.searchParams.has("headers")) {
      const answer = await stub.fetch(request);
      return new Response([...answer.headers.keys()].join());
    }
    if (url.searchParams.has("large")) return new Response("x".repeat(64 << 20));
    const value = url.searchParams.get("rpc");
    if (value === null) return stub.fetch(request);
    return stub.add(value, url.searchParams.has("stay")).then(
      (rows) => new Response(rows),
      (error) => new Response(error.message, { status: 500 }),
    );
  },
};

export class Child extends DurableObject {
  put(value) {
    this.ctx.storage.kv.put("value", value);
  }
  get() { return this.ctx.storage.kv.get("value"); }
}

export class Room extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  async add(value, stay) {
    this.sql.exec("INSERT INTO kept VALUES (?)", value);
    if (stay) await new Promise(() => setTimeout(() => {}, 1e6));
    const rows = this.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    return rows.map((row) => row.value).join();
  }
  async fetch(request) {
    const params = new URL(request.url).searchParams;
    if (request.body && !params.has("unread")) {
      const { byteLength } = await request.arrayBuffer();
      if (params.has("size")) return new Response([byteLength, request.headers.get("expect")]);
    }
    if (params.has("alarm")) {
      await this.ctx.storage.setAlarm(Date.now());
      await new Promise((done) => { this.rang = done; });
      return new Response("the alarm ended");
    }
    if (params.has("hang")) await new Promise(() => setTimeout(() => {}, 1e6));
    // One statement that does not end by itself.
    if (params.has("busy")) {
      this.sql.exec(`INSERT INTO kept WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL
        SELECT i + 1 FROM n WHERE i < 100000000000) SELECT count(*) FROM n`);
    }
    if (params.has("facet")) {
      const facet = this.ctx.facets.get("f", () => ({ class: this.ctx.exports.Child }));
      await facet.put(params.get("facet"));
    }
    if (params.has("delete")) this.ctx.facets.delete("f");
    // One transaction of so many megabytes, which stays open for so many seconds more.
    if (params.has("mb")) this.ctx.storage.transactionSync(() => {
      this.sql.exec(`INSERT INTO kept WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL
        SELECT i + 1 FROM n WHERE i < ?) SELECT hex(randomblob(500000)) FROM n`, Number(params.get("mb")));
      // The clock of a Worker stands still meanwhile, and that of SQLite does not.
      const now = () => this.sql.exec("SELECT unixepoch('subsec') AS now").one().now;
      const until = now() + Number(params.get("open") ?? 0);
      while (now() < until);
    });
    const value = params.get("put");
    if (params.has("socket")) {
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    // A write that comes after the answer.
    const later = params.get("later");
    const write = () => this.sql.exec("INSERT INTO kept VALUES (?)", later);
    const pause = (ms) => new Promise((done) => setTimeout(done, ms));
    const child = () => this.ctx.facets.get("f", () => ({ class: this.ctx.exports.Child }));
    switch (params.get("from")) {
      case "work": this.ctx.waitUntil(pause(200).then(write)); break;
      case "facet": this.ctx.waitUntil(pause(200).then(() => child().put(later))); break;
      case "alarm": this.later = write; await this.ctx.storage.setAlarm(Date.now()); break;
      case "interval": setInterval(write, 50); break;
    }
    if (params.has("child")) return new Response(await child().get());
    const after = params.get("after");
    if (after) setTimeout(() => this.sql.exec("INSERT INTO kept VALUES (?)", after), 200);
    if (value) this.sql.exec("INSERT INTO kept VALUES (?)", value);
    if (params.has("ms")) {
      await new Promise((done) => setTimeout(done, Number(params.get("ms"))));
    }
    const effect = params.get("effect");
    if (effect) await (await fetch(`http://${effect}/.well-known/celld/health`)).text();
    // The write is done, and the answer does not come.
    if (params.has("stay")) await new Promise(() => setTimeout(() => {}, 1e6));
    const rows = this.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    return new Response(rows.map((row) => row.value).join());
  }
  webSocketMessage(socket, value) {
    this.sql.exec("INSERT INTO kept VALUES (?)", value);
    socket.send("kept");
  }
  async alarm() {
    // It sets its next time first, and its work takes long.
    if (this.later) {
      await this.ctx.storage.setAlarm(Date.now() + 3600000);
      this.later();
      await new Promise((done) => setTimeout(done, 60000));
      return;
    }
    await new Promise((done) => setTimeout(done, 6000));
    this.rang();
  }
}
"#;

/// The record of a loss beside a log, and a case of one for the operator.
const ANY_LOSS: &str = "%loss%.json";

/// The local bucket, whose objects are the rows of one SQLite table.
struct Store(PathBuf);

impl Store {
    /// Run `work` on the store. Two nodes write to it, and each call of theirs
    /// opens and closes the file. A machine under load can keep a reader out
    /// for so long that SQLite gives up.
    fn with<T>(&self, work: impl Fn(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked, FileLockingProtocolFailed};
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let done = rusqlite::Connection::open(&self.0).and_then(|db| {
                db.busy_timeout(Duration::from_secs(10))?;
                work(&db)
            });
            match done {
                Ok(done) => return done,
                Err(error)
                    if matches!(
                        error.sqlite_error_code(),
                        Some(DatabaseBusy | DatabaseLocked | FileLockingProtocolFailed)
                    ) && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("{}: {error}", self.0.display()),
            }
        }
    }

    /// The statements take effect together or not at all, so they can be tried
    /// again.
    fn execute(&self, sql: &str) {
        self.with(|db| {
            let transaction = db.unchecked_transaction()?;
            transaction.execute_batch(sql)?;
            transaction.commit()
        });
    }

    /// Refuse every object of a cell's own history, as a bucket that is slow
    /// or unavailable does. Node bundles, leases and ownership still land.
    fn refuse_cells(&self) {
        self.execute(
            "CREATE TRIGGER refuse_cells BEFORE INSERT ON objects
             WHEN NEW.key LIKE '%cells/%/ltx/%'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
        );
    }

    /// Refuse the rows of the cells and the bundles of the nodes' logs too: a
    /// write is then on the disk of the other node alone.
    fn refuse_rows(&self) {
        self.execute(
            "CREATE TRIGGER refuse_rows BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx%'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
        );
    }

    fn accept_rows(&self) {
        self.execute("DROP TRIGGER refuse_rows");
    }

    fn accept_cells(&self) {
        self.execute("DROP TRIGGER refuse_cells");
    }

    /// Fail every request until `come_back`. The view keeps a node that opens
    /// the store from a new, empty table.
    fn go_away(&self) {
        self.execute(
            "ALTER TABLE objects RENAME TO away; CREATE VIEW objects AS SELECT * FROM nowhere;",
        );
    }

    fn come_back(&self) {
        self.execute("DROP VIEW objects; ALTER TABLE away RENAME TO objects;");
    }

    /// A field of a JSON object.
    fn text(&self, key: &str, path: &str) -> String {
        let sql = "SELECT json_extract(CAST(body AS TEXT), ?2) FROM objects WHERE key = ?1";
        self.with(|db| db.query_row(sql, [key, path], |row| row.get(0)))
    }

    /// Let the lease of a dead node end this many milliseconds from now.
    fn end_lease(&self, node: &str, in_ms: u64) {
        let expires_ms = celld::ownership_store::now_ms() + in_ms;
        self.execute(&format!(
            "UPDATE objects SET body = CAST(json_set(CAST(body AS TEXT), '$.expires_ms',
             {expires_ms}) AS BLOB) WHERE key LIKE '%nodes/{node}.json'"
        ));
    }

    /// The cells whose record names `node`.
    fn owned_by(&self, node: &str) -> usize {
        let sql = "SELECT count(*) FROM objects WHERE key LIKE '%cells/%/own.json'
                   AND json_extract(CAST(body AS TEXT), '$.node') = ?1";
        self.with(|db| db.query_row(sql, [node], |row| row.get(0)))
    }

    fn count(&self, pattern: &str) -> usize {
        let sql = "SELECT count(*) FROM objects WHERE key LIKE ?1";
        self.with(|db| db.query_row(sql, [pattern], |row| row.get(0)))
    }
}

async fn deploy(root: &Path) -> Store {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let store = Store(root.join("objects.sqlite3"));
    let bucket = celld::dev::open_local_bucket(&store.0).unwrap();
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
    store
}

/// A lease of five minutes, as long for an operation that waits for a
/// successor, and a stop that sits out more than that without progress. A node
/// that waits for any of them is far over [`NO_WAIT`]; one that waits for none
/// is far below it, also on a machine under load.
const LONG_WAITS: [(&str, &str); 3] = [
    ("CELLD_TTL_MS", "300000"),
    ("CELLD_OPERATION_DEADLINE_MS", "300000"),
    ("CELLD_SHUTDOWN_TOTAL_MS", "600000"),
];
const NO_WAIT: Duration = Duration::from_secs(120);

/// A node gives up on a follower that is slower than 25 ms for two seconds, or
/// once than 1.5 seconds, and its writes then go to the bucket. A slow test
/// machine must not do that to the only follower.
const KEEP_FOLLOWER: [(&str, &str); 2] = [
    ("CELLD_LOG_EVICT_BUDGET_MS", "30000"),
    ("CELLD_LOG_EVICT_BACKSTOP_MS", "30000"),
];

struct Node {
    child: Child,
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

async fn logged_within(log: &Mutex<String>, text: &str, seconds: u64) {
    let started = Instant::now();
    while !log.lock().unwrap().contains(text) {
        assert!(
            started.elapsed() < Duration::from_secs(seconds),
            "no {text:?} in\n{}",
            log.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

impl Node {
    /// Start a node with a name, a disk and an address of its own.
    async fn start(root: &Path, name: &str) -> Self {
        Self::start_with(root, name, &[]).await
    }

    /// Start the process of a node, which writes its output to the log.
    fn spawn(root: &Path, name: &str, env: &[(&str, &str)]) -> (Child, Arc<Mutex<String>>) {
        let node = Command::new(env!("CARGO_BIN_EXE_celld"));
        Self::spawn_command(node, root, name, env)
    }

    /// The node raises its soft limit to the hard one, so this sets both.
    fn spawn_with_open_files(root: &Path, name: &str, limit: usize) -> (Child, Arc<Mutex<String>>) {
        let mut shell = Command::new("/bin/sh");
        shell.args(["-c", "ulimit -n $0 && exec \"$@\""]);
        shell.args([&limit.to_string(), env!("CARGO_BIN_EXE_celld")]);
        Self::spawn_command(shell, root, name, &[])
    }

    fn spawn_command(
        mut command: Command,
        root: &Path,
        name: &str,
        env: &[(&str, &str)],
    ) -> (Child, Arc<Mutex<String>>) {
        command
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            // The no-progress interval is five eighths of this.
            .env("CELLD_SHUTDOWN_TOTAL_MS", "8000")
            .env("RUST_LOG", "info")
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if env.iter().any(|(name, _)| *name == "S3_ENDPOINT") {
            command.env_remove("CELLD_INTERNAL_DEV_STORE");
        }
        let mut child = command.spawn().unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        (child, log)
    }

    async fn start_with(root: &Path, name: &str, env: &[(&str, &str)]) -> Self {
        let (child, log) = Self::spawn(root, name, env);
        Self::ready(child, log).await
    }

    /// Wait until the process answers.
    async fn ready(mut child: Child, log: Arc<Mutex<String>>) -> Self {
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
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(20))
                .build()
                .unwrap(),
        };
        while node.get("/.well-known/celld/health").await.unwrap().0 != 200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node
    }

    async fn get(&self, path: &str) -> reqwest::Result<(u16, String)> {
        let url = format!("http://{}{path}", self.address);
        let response = self.client.get(url).send().await?;
        Ok((response.status().as_u16(), response.text().await?))
    }

    /// Wait until the bucket has every row that a follower confirmed.
    async fn all_in_the_bucket(&self) {
        let internal = {
            let log = self.log.lock().unwrap();
            let line = log
                .lines()
                .find_map(|line| line.strip_prefix("celld internal listening on "));
            line.unwrap().split_whitespace().next().unwrap().to_owned()
        };
        let state = format!("http://{internal}/state");
        for _ in 0..1000 {
            let state: serde_json::Value = self
                .client
                .get(&state)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let alone = state.get("oldest_confirmed_row_not_in_the_bucket_ms");
            if alone.expect("the state names it").is_null() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("rows stay on the nodes alone");
    }

    fn logged(&self, text: &str) -> bool {
        self.log.lock().unwrap().contains(text)
    }

    async fn wait_for(&self, text: &str) {
        self.wait_within(text, 30).await;
    }

    async fn wait_within(&self, text: &str, seconds: u64) {
        logged_within(&self.log, text, seconds).await;
    }

    /// Suspend the node, but not while it writes to the bucket. The bucket of these tests
    /// is one file of SQLite, and a node that is suspended then keeps every other one from
    /// writing. A real bucket knows no such thing.
    async fn freeze(&self, store: &Store) {
        let pid = self.child.id().unwrap().to_string();
        let signal = async |how: &str| {
            let done = Command::new("kill").args([how, &pid]).status().await;
            assert!(done.unwrap().success());
        };
        for _ in 0..1000 {
            signal("-STOP").await;
            let free = rusqlite::Connection::open(&store.0).and_then(|db| {
                db.busy_timeout(Duration::from_millis(200))?;
                db.execute_batch("BEGIN IMMEDIATE; ROLLBACK")
            });
            if free.is_ok() {
                return;
            }
            signal("-CONT").await;
            tokio::time::sleep(Duration::from_millis(7)).await;
        }
        panic!("the node always writes to the bucket");
    }

    /// Kill the node, as an out-of-memory kill does.
    async fn kill(mut self) {
        self.child.kill().await.unwrap();
    }

    /// Stop the node as a rolling restart does, and return its log.
    async fn stop(mut self) -> String {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let log = self.log.lock().unwrap().clone();
        log
    }

    /// A success with other rows is a lost write.
    async fn assert_rows(&self, cell: usize, rows: &str) {
        assert_eq!(self.rows(cell).await, rows, "cell {cell}");
    }

    /// Read a cell until it shows these rows.
    async fn assert_rows_within(&self, cell: usize, rows: &str) {
        let started = Instant::now();
        while self.get(&format!("/{cell}")).await.unwrap().1 != rows {
            assert!(started.elapsed() < Duration::from_secs(20), "cell {cell}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Read a cell until it answers. An error is a cell that is still being
    /// recovered.
    async fn rows(&self, cell: usize) -> String {
        let started = Instant::now();
        loop {
            let reply = self.get(&format!("/{cell}")).await;
            if let Ok((200, body)) = reply {
                return body;
            }
            assert!(started.elapsed() < RECOVERY_LIMIT, "cell {cell}: {reply:?}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(240), test).await })
        .expect("the rolling restart test timed out");
}

#[test]
fn a_donor_that_cannot_evict_does_not_release_its_cells() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let (first, second) = tokio::join!(
            Node::start(root.path(), "first"),
            Node::start(root.path(), "second")
        );
        first.wait_for("fleet acks enabled").await;

        // From here a write is acknowledged by the other node's disk alone.
        store.refuse_cells();
        for cell in 0..CELLS {
            for (value, rows) in [("a", "a"), ("b", "a,b")] {
                let reply = first.get(&format!("/{cell}?put={value}")).await.unwrap();
                assert_eq!(reply, (200, rows.into()));
            }
        }

        let log = first.stop().await;
        assert!(log.contains("shutdown_handoff_stalled"), "{log}");
        assert_eq!(store.count("%cells/%/ltx/%"), 0);
        store.accept_cells();

        for cell in 0..CELLS {
            second.assert_rows(cell, "a,b").await;
        }

        // The restart goes on: a new node replaces the first one, and then the
        // node that holds the only copy on a disk stops too.
        let third = Node::start(root.path(), "third").await;
        second.stop().await;
        for cell in 0..CELLS {
            third.assert_rows(cell, "a,b").await;
        }
        // The log said that a stop did not finish, and nothing is lost.
        assert_eq!(store.count(ANY_LOSS), 0);
    });
}

/// `ctx.facets.delete()` removes the bucket prefix of a facet and leaves its
/// newer rows in the node's log. The rows before them are gone then. If the
/// node dies, its other cells must still open on a peer.
#[test]
fn a_deleted_facet_does_not_hold_back_the_cells_of_a_dead_node() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let folds = [("CELLD_LTX_COMPACTION_MIN_TXIDS", "2")];
        let (first, second) = tokio::join!(
            Node::start_with(root.path(), "first", &folds),
            Node::start(root.path(), "second")
        );
        first.wait_for("fleet acks enabled").await;

        // The first rows of the facet and of its root reach their prefixes.
        let started = Instant::now();
        let mut writes = 0;
        while store.count("%cells/%/facets/%/ltx/%") == 0 || writes < 6 {
            assert!(started.elapsed() < Duration::from_secs(30));
            let reply = first
                .get(&format!("/owner?facet={writes}&put=x"))
                .await
                .unwrap();
            assert_eq!(reply.0, 200, "{reply:?}");
            writes += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The bundles that carried these rows go, up to a maintenance tick
        // later, and the prefix is then their only copy.
        first.wait_within("drained bundles deleted", 45).await;
        // From here every write is in the node log alone.
        store.refuse_cells();
        tokio::time::sleep(Duration::from_secs(1)).await;
        for cell in 0..CELLS {
            let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }
        assert_eq!(first.get("/owner?facet=last").await.unwrap().0, 200);
        assert_eq!(first.get("/owner?delete").await.unwrap().0, 200);
        let started = Instant::now();
        while store.count("%cells/%/facets/%/ltx/%") > 0 {
            assert!(started.elapsed() < Duration::from_secs(30));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        first.kill().await;
        store.accept_cells();

        for cell in 0..CELLS {
            second.assert_rows(cell, "a").await;
        }
        second.wait_for("if the application deleted it").await;
        assert_eq!(store.count("%log/first/%.hole-%.ltxb"), 1);
        assert_eq!(store.count("%log/first/%.hole-%.loss.json"), 1);
        assert_eq!(store.count("%cells/%/facets/%/ltx/%"), 0);
    });
}

/// A pod gets the address of a replaced follower. The recovery of a dead node
/// then asks the wrong node, and its refusal must not look like an answer of
/// the follower, or the cells of the dead node stay down while the pod lives.
#[test]
fn a_node_at_the_address_of_a_replaced_follower_blocks_no_recovery() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let first = Node::start(root.path(), "first").await;
        let bucket = celld::dev::open_local_bucket(&store.0).unwrap();
        let (lease, _) = bucket.get("nodes/first.json").await.unwrap().unwrap();
        let lease: serde_json::Value = serde_json::from_slice(&lease).unwrap();
        // Both sessions ended long ago. The follower's own log is sealed.
        for (node, address, state) in [
            ("replaced", lease["addr"].clone(), "sealed"),
            ("dead", "127.0.0.1:1".into(), "open"),
        ] {
            let record = serde_json::json!({
                "node": node, "addr": address, "expires_ms": 1,
                "ownership_index_generation": "g1",
                "log": { "state": state, "epoch": 1, "ensemble": ["replaced"],
                         "tiered": 0, "active": true },
            });
            let record = serde_json::to_vec(&record).unwrap();
            let key = format!("nodes/{node}.json");
            bucket.put(&key, record).await.unwrap();
        }

        // Both nodes sweep dead sessions. The one whose own grace for the
        // follower ends first, 30 seconds after its start, seals the log.
        let second = Node::start(root.path(), "second").await;
        let started = Instant::now();
        while !first.logged("node log recovered and sealed")
            && !second.logged("node log recovered and sealed")
        {
            assert!(started.elapsed() < Duration::from_secs(75));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(store.count("%log/dead/g1.e1.loss.json"), 1);
        assert!(first.logged("celld listening on "));
    });
}

/// A store that fails for longer than a lease and the grace stops every node.
/// They come back one after the other, each on its own disk. The first one up
/// must wait for the next, which holds the last writes of its predecessor.
#[test]
fn nodes_that_come_back_one_by_one_after_an_outage_lose_nothing() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        // The shortest grace, 20 seconds, needs a lease under 7.
        let env = [&[("CELLD_TTL_MS", "5000")], &KEEP_FOLLOWER[..]].concat();
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;

        store.refuse_rows();
        // The bucket is no proof here, so a write that the follower did not
        // take in time fails. Only a success is a promise.
        let mut promised = Vec::new();
        for cell in 0..CELLS {
            let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
            if reply.0 == 200 {
                promised.push(cell);
            }
        }
        assert!(
            promised.len() > CELLS / 2,
            "only {promised:?} were written\n{}\n{}",
            first.log.lock().unwrap(),
            second.log.lock().unwrap()
        );
        first.kill().await;
        second.kill().await;
        assert_eq!(store.count("%.ltx%"), 0);
        store.accept_rows();
        tokio::time::sleep(Duration::from_secs(27)).await;

        let (first, second) = tokio::join!(start("first"), async {
            tokio::time::sleep(Duration::from_secs(8)).await;
            start("second").await
        });
        for cell in promised {
            first.assert_rows(cell, "a").await;
            second.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0);
    });
}

/// An address for a node that is not at it all the time. It is below the ports that a
/// system gives to whoever asks for any (from 32768 on Linux and 49152 on macOS), so
/// that nobody gets it while the node is away. Each process begins at another place.
fn free_address() -> String {
    use std::hash::{BuildHasher, RandomState};
    use std::sync::atomic::{AtomicU64, Ordering};
    const PORTS: std::ops::Range<u64> = 20_000..32_000;
    static NEXT: LazyLock<AtomicU64> =
        LazyLock::new(|| AtomicU64::new(RandomState::new().hash_one(0) >> 1));
    loop {
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = PORTS.start + next % (PORTS.end - PORTS.start);
        let address = format!("127.0.0.1:{port}");
        if std::net::TcpListener::bind(&address).is_ok() {
            return address;
        }
    }
}

/// A pair in which each node acknowledged writes that only the disk of the
/// other one has, killed at one moment.
struct KilledPair {
    store: Store,
    /// Where the other nodes reached each of them.
    addresses: [String; 2],
    promised: Vec<usize>,
}

impl KilledPair {
    /// Their disks do not prove that they are complete, as after a restart of the
    /// machines, so each of them needs the other one.
    async fn new(root: &Path, env: &[(&str, &str)]) -> Self {
        let pair = Self::with_proof(root, env).await;
        for name in ["first", "second"] {
            std::fs::remove_file(root.join(name).join("session.json")).unwrap();
        }
        pair
    }

    /// Only the processes ended.
    async fn with_proof(root: &Path, env: &[(&str, &str)]) -> Self {
        let store = deploy(root).await;
        let addresses = [free_address(), free_address()];
        let at = |address| [env, &[("CELLD_INTERNAL_ADDR", address)]].concat();
        let (envs, names) = (
            addresses.each_ref().map(|address| at(address)),
            ["first", "second"],
        );
        let (first, second) = tokio::join!(
            Node::start_with(root, names[0], &envs[0]),
            Node::start_with(root, names[1], &envs[1])
        );
        first.wait_for("fleet acks enabled").await;
        second.wait_for("fleet acks enabled").await;
        store.refuse_rows();
        // The bucket is no proof here, so only a success is a promise.
        let mut promised = Vec::new();
        for (node, cells) in [(&first, 0..CELLS), (&second, CELLS..2 * CELLS)] {
            let before = promised.len();
            for cell in cells {
                if node.get(&format!("/{cell}?put=a")).await.unwrap().0 == 200 {
                    promised.push(cell);
                }
            }
            assert!(promised.len() - before > CELLS / 2, "{promised:?}");
        }
        assert!(store.owned_by("first") > 0 && store.owned_by("second") > 0);
        tokio::join!(first.kill(), second.kill());
        assert_eq!(store.count("%.ltx%"), 0);
        store.accept_rows();
        Self {
            store,
            addresses,
            promised,
        }
    }

    /// Start both again on their disks, the second one `apart` later, and
    /// expect every write.
    async fn comes_back(&self, root: &Path, envs: [&[(&str, &str)]; 2], apart: Duration) {
        let (first, second) = tokio::join!(Node::start_with(root, "first", envs[0]), async {
            tokio::time::sleep(apart).await;
            Node::start_with(root, "second", envs[1]).await
        });
        let mut lost = Vec::new();
        for cell in &self.promised {
            if first.rows(*cell).await != "a" || second.rows(*cell).await != "a" {
                lost.push(cell);
            }
        }
        let promised = self.promised.len();
        assert!(
            lost.is_empty(),
            "lost {} of {promised}: {lost:?}",
            lost.len()
        );
        assert_eq!(self.store.count(ANY_LOSS), 0);
    }
}

/// The shortest grace, 20 seconds, needs a lease under 7.
fn short_lease() -> Vec<(&'static str, &'static str)> {
    [&[("CELLD_TTL_MS", "5000")], &KEEP_FOLLOWER[..]].concat()
}

/// Both nodes of a pair die at one moment and start again on their own disks,
/// but at other addresses. Each needs rows that only the other one has, and
/// neither can publish a lease before it has them.
#[test]
fn a_pair_that_comes_back_at_new_addresses_loses_nothing() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = short_lease();
        let pair = KilledPair::new(root.path(), &env).await;
        pair.comes_back(root.path(), [&env, &env], Duration::ZERO)
            .await;
    });
}

/// The first one waits for the second as long as for one at its old address.
#[test]
fn a_pair_that_comes_back_at_new_addresses_one_by_one_loses_nothing() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        // The lease of 10 seconds, whose grace is 30.
        let env = &KEEP_FOLLOWER[..];
        let pair = KilledPair::new(root.path(), env).await;
        pair.comes_back(root.path(), [env, env], Duration::from_secs(20))
            .await;
    });
}

/// An outage of 45 seconds, after which the second node starts 35 seconds later
/// than the first. That is longer than the grace of 30 seconds for a lease of
/// 10, but each of them has the rows that it acknowledged on its own disk.
#[test]
fn a_neighbour_that_comes_back_after_the_grace_loses_nothing() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = &KEEP_FOLLOWER[..];
        let pair = KilledPair::with_proof(root.path(), env).await;
        tokio::time::sleep(Duration::from_secs(45)).await;
        pair.comes_back(root.path(), [env, env], Duration::from_secs(35))
            .await;
    });
}

/// A boot that is killed after it has published its address leaves one where
/// nobody answers. The next one starts at another address again.
#[test]
fn a_boot_that_ends_half_way_does_not_mislead_the_next_one() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = short_lease();
        let pair = KilledPair::new(root.path(), &env).await;
        for name in ["first", "second"] {
            let (mut child, log) = Node::spawn(root.path(), name, &env);
            logged_within(&log, "publishing the address of this boot", 30).await;
            logged_within(&log, "1 member(s) undecided", 30).await;
            child.kill().await.unwrap();
        }
        pair.comes_back(root.path(), [&env, &env], Duration::ZERO)
            .await;
    });
}

#[test]
fn a_pair_of_which_one_comes_back_at_its_old_address_loses_nothing() {
    run(async {
        for apart in [0, 10] {
            let root = tempfile::tempdir().unwrap();
            let env = short_lease();
            let pair = KilledPair::new(root.path(), &env).await;
            let old = [&env[..], &[("CELLD_INTERNAL_ADDR", &pair.addresses[0])]].concat();
            pair.comes_back(root.path(), [&old, &env], Duration::from_secs(apart))
                .await;
        }
    });
}

/// The other node never comes, and a node with another name has got its
/// address. That one is not taken for it, and the wait ends after the grace.
#[test]
fn a_node_at_a_new_address_does_not_wait_for_ever_for_the_other_one() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = short_lease();
        let pair = KilledPair::new(root.path(), &env).await;
        let taken = [&env[..], &[("CELLD_INTERNAL_ADDR", &pair.addresses[1])]].concat();
        let started = Instant::now();
        let (first, _stranger) = tokio::join!(
            Node::start_with(root.path(), "first", &env),
            Node::start_with(root.path(), "stranger", &taken)
        );
        let took = started.elapsed();
        assert!(took > Duration::from_secs(20), "{took:?}");
        assert!(took < Duration::from_secs(90), "{took:?}");
        assert_eq!(pair.store.count("%log/first/%.loss.json"), 1);
        // The rows of the other one are on the disk of this one, and so are its own,
        // proven or not.
        for cell in &pair.promised {
            first.assert_rows(*cell, "a").await;
        }
        assert_eq!(pair.store.count("%log/second/%.loss.json"), 0);
    });
}

/// The other node never comes back. Everything that this one has promised is on
/// its own disk, so it neither waits for the grace nor gives anything up.
#[test]
fn a_node_that_was_killed_needs_only_its_own_disk() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = short_lease();
        let pair = KilledPair::with_proof(root.path(), &env).await;
        let started = Instant::now();
        let first = Node::start_with(root.path(), "first", &env).await;
        let took = started.elapsed();
        assert!(took < Duration::from_secs(20), "{took:?}");
        for cell in &pair.promised {
            first.assert_rows(*cell, "a").await;
        }
        assert_eq!(pair.store.count(ANY_LOSS), 0);
    });
}

/// Whether a node that says nothing has ended, and else its state and processor time.
/// Once such a node had written not a single line in a minute.
fn doing(child: &mut Child) -> String {
    let ended = child.try_wait();
    let pid = child.id().map(|pid| pid.to_string()).unwrap_or_default();
    let mut ps = std::process::Command::new("ps");
    let seen = ps.args(["-o", "state=,etime=,time=", "-p", &pid]).output();
    let seen = seen.map(|seen| String::from_utf8_lossy(&seen.stdout).trim().to_owned());
    format!("ended: {ended:?}, process {pid}: {seen:?}")
}

/// Another node was quicker and recovers the log of the first one, whose disk it
/// does not have. The first one comes back in the middle of that, or when the log
/// is sealed and the loss recorded. Its rows are intact either way.
async fn another_node_recovers_the_log_first(proof: bool, sealed: bool, s3: bool) {
    let root = tempfile::tempdir().unwrap();
    let env = short_lease();
    let pair = if proof {
        KilledPair::with_proof(root.path(), &env).await
    } else {
        KilledPair::new(root.path(), &env).await
    };
    let front = s3.then(|| SlowS3::serve(&pair.store, |_, _, _| false));
    let through = front.as_ref().map(SlowS3::env);
    let env = [&env[..], through.as_ref().map_or(&[], |env| &env[..])].concat();
    let (mut child, log) = Node::spawn(root.path(), "stranger", &env);
    let lease = "SELECT count(*) FROM objects WHERE key LIKE '%nodes/first.json'
                 AND json_extract(CAST(body AS TEXT), '$.log.claimant') = 'stranger'";
    let claimed = || {
        pair.store
            .with(|db| db.query_row(lease, [], |row| row.get::<_, u32>(0)))
    };
    let started = Instant::now();
    while claimed() == 0 {
        assert!(
            started.elapsed() < RECOVERY_LIMIT,
            "no claim; {}\n{}",
            doing(&mut child),
            log.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if sealed {
        while pair.store.count("%log/first/%.loss.json") == 0 {
            assert!(
                started.elapsed() < RECOVERY_LIMIT,
                "{}",
                log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let first = Node::start_with(root.path(), "first", &env).await;
    // The other cells are those of the second one. It never comes back, and this
    // disk had them as its follower, so they can be given up with the log.
    let own: Vec<_> = (pair.promised.iter().copied())
        .filter(|cell| *cell < CELLS)
        .collect();
    let mut lost = Vec::new();
    for cell in &own {
        if first.rows(*cell).await != "a" {
            lost.push(cell);
        }
    }
    let show = |log: &Mutex<String>| {
        let log = log.lock().unwrap();
        let words = ["node_log", "own disk", "loss", "recover", "took"];
        let lines = log
            .lines()
            .filter(|line| words.iter().any(|word| line.contains(word)));
        lines.collect::<Vec<_>>().join("\n")
    };
    let (theirs, ours) = (show(&log), show(&first.log));
    drop(child);
    let count = own.len();
    let missing = lost.len();
    assert!(
        lost.is_empty(),
        "lost {missing} of {count}: {lost:?}\n{theirs}\n--\n{ours}"
    );
}

#[test]
fn a_node_that_comes_back_while_another_one_recovers_its_log_loses_nothing() {
    run(another_node_recovers_the_log_first(true, false, false));
}

#[test]
fn a_node_that_comes_back_to_a_log_that_another_one_gave_up_loses_nothing() {
    run(another_node_recovers_the_log_first(true, true, false));
}

/// The client of S3 does not find everything that the local store does.
#[test]
fn a_node_that_comes_back_to_a_log_that_another_one_gave_up_loses_nothing_over_s3() {
    run(another_node_recovers_the_log_first(true, true, true));
}

#[test]
fn a_node_without_a_proof_gives_its_rows_to_a_log_that_another_one_gave_up() {
    run(another_node_recovers_the_log_first(false, true, false));
}

/// The same with a disk that is empty: the wait, the record of the loss, and what
/// becomes of the rows that the follower has.
#[test]
fn a_node_that_lost_its_disk_waits_and_records_the_loss() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = short_lease();
        let pair = KilledPair::new(root.path(), &env).await;
        std::fs::remove_dir_all(root.path().join("first")).unwrap();
        let started = Instant::now();
        let _first = Node::start_with(root.path(), "first", &env).await;
        let took = started.elapsed();
        assert!(took > Duration::from_secs(20), "{took:?}");
        assert_eq!(pair.store.count("%log/first/%.loss.json"), 1);

        // The follower comes back too late, with the only copy of the rows. Its
        // disk can go with its pod, so it brings them to the bucket.
        let second = Node::start_with(root.path(), "second", &env).await;
        second.wait_for("copied lost rows to the bucket").await;
        assert!(pair.store.count("%log/first/%.late-second-%.ltxb") > 0);
        assert!(second.logged("this follower came back after a loss was recorded"));

        // It had every row of the first node, so no case of that log is only possible any
        // more. Its own log was given up too, and its disk cannot prove that it is complete.
        let bucket = celld::dev::open_local_bucket(&pair.store.0).unwrap();
        let started = Instant::now();
        loop {
            let cases = celld::losses::page(&bucket, None, 1000, false).await;
            let mut cases = cases.unwrap().losses;
            cases.retain(|case| case.source.starts_with("first/"));
            let proven = Some(celld::losses::Certainty::Proven);
            if !cases.is_empty() && cases.iter().all(|case| case.row.certainty == proven) {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(60), "{cases:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
}

/// Nobody has the last writes of the pair. The next node says of each cell that it can
/// have lost some, before it opens one.
#[test]
fn a_pair_that_lost_both_disks_names_the_cells_that_lost_writes() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = short_lease();
        let pair = KilledPair::new(root.path(), &env).await;
        for name in ["first", "second"] {
            std::fs::remove_dir_all(root.path().join(name)).unwrap();
        }
        let owned = pair.store.owned_by("first") + pair.store.owned_by("second");
        let third = Node::start_with(root.path(), "third", &env).await;
        assert_eq!(third.rows(pair.promised[0]).await, "");
        let started = Instant::now();
        while pair.store.count("%.loss.json") < 2 {
            assert!(started.elapsed() < Duration::from_secs(90));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        for cell in &pair.promised {
            assert_eq!(third.rows(*cell).await, "", "cell {cell}");
        }
        let bucket = celld::dev::open_local_bucket(&pair.store.0).unwrap();
        let cases = celld::losses::page(&bucket, None, 1000, false)
            .await
            .unwrap();
        let named: std::collections::BTreeSet<_> = cases
            .losses
            .iter()
            .filter_map(|case| case.row.cell.as_ref())
            .collect();
        assert_eq!(named.len(), owned, "{cases:?}");
        assert_eq!(cases.losses.len(), owned, "{cases:?}");
        for case in &cases.losses {
            assert_eq!(case.row.certainty, Some(celld::losses::Certainty::Possible));
            assert_eq!(case.reason, celld::losses::Reason::LogEpochLost);
        }
    });
}

/// Writes that never stop: up to the kill, and again as soon as the first node is
/// back. The second one comes a minute later.
#[test]
fn a_pair_killed_under_writes_keeps_every_one_of_them() {
    async fn write(node: &Node, kept: &mut [String], until: impl Fn() -> bool) {
        let mut round = 0;
        while !until() {
            for (cell, rows) in kept.iter_mut().enumerate() {
                let value = format!("v{round}");
                match node.get(&format!("/{cell}?put={value}")).await {
                    Ok((200, now)) => *rows = now,
                    _ => return,
                }
            }
            round += 1;
        }
    }
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = &KEEP_FOLLOWER[..];
        let store = deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        let mut kept = vec![String::new(); 8];
        let started = Instant::now();
        write(&first, &mut kept, || {
            started.elapsed() > Duration::from_secs(4)
        })
        .await;
        // The last ones are only in the log.
        store.refuse_rows();
        write(&first, &mut kept, || {
            started.elapsed() > Duration::from_secs(7)
        })
        .await;
        tokio::join!(first.kill(), second.kill());
        store.accept_rows();
        let first = start("first").await;
        for (cell, rows) in kept.iter_mut().enumerate() {
            let now = first.rows(cell).await;
            // A row more can be one whose answer was lost.
            assert!(
                now.starts_with(rows.as_str()),
                "cell {cell}: {rows} became {now}"
            );
            *rows = now;
        }
        let again = Instant::now();
        write(&first, &mut kept, || {
            again.elapsed() > Duration::from_secs(50)
        })
        .await;
        assert!(again.elapsed() > Duration::from_secs(50), "a write failed");
        let _second = start("second").await;
        for (cell, rows) in kept.iter().enumerate() {
            first.assert_rows(cell, rows).await;
        }
        assert_eq!(store.count(ANY_LOSS), 0);
    });
}

/// The follower has taken the cells over and written to them when the node that
/// was killed starts again on its disk. The old rows there change nothing.
#[test]
fn a_node_that_comes_back_leaves_the_cells_of_another_one_alone() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (store, second, promised) = dead_leader(root.path(), &short_lease()).await;
        for cell in &promised {
            assert_eq!(second.rows(*cell).await, "a", "cell {cell}");
            let put = second.get(&format!("/{cell}?put=b")).await.unwrap();
            assert_eq!(put, (200, "a,b".into()));
        }
        let first = Node::start_with(root.path(), "first", &short_lease()).await;
        for cell in &promised {
            first.assert_rows(*cell, "a,b").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0);
    });
}

/// The store comes back for a moment, fails again for longer than the grace,
/// and comes back for good. The first node ran all that time but could not see
/// its follower, which had no store to start with. It must not count that time.
#[test]
fn a_node_that_waited_through_a_second_outage_has_not_waited_for_its_follower() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [&[("CELLD_TTL_MS", "5000")], &KEEP_FOLLOWER[..]].concat();
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        store.refuse_rows();
        let mut promised = Vec::new();
        for cell in 0..CELLS {
            let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
            if reply.0 == 200 {
                promised.push(cell);
            }
        }
        assert!(
            promised.len() > CELLS / 2,
            "only {promised:?} were written\n{}\n{}",
            first.log.lock().unwrap(),
            second.log.lock().unwrap()
        );
        first.kill().await;
        second.kill().await;
        // The own disk alone does not prove that it is complete.
        std::fs::remove_file(root.path().join("first/session.json")).unwrap();
        store.accept_rows();
        tokio::time::sleep(Duration::from_secs(27)).await;

        let (child, log) = Node::spawn(root.path(), "first", &env);
        logged_within(&log, "1 member(s) undecided", 30).await;
        store.go_away();
        // The grace is 20 seconds.
        tokio::time::sleep(Duration::from_secs(26)).await;
        store.come_back();
        let (first, second) = tokio::join!(Node::ready(child, log), async {
            tokio::time::sleep(Duration::from_secs(8)).await;
            start("second").await
        });
        assert_eq!(store.count(ANY_LOSS), 0);
        for cell in promised {
            first.assert_rows(cell, "a").await;
            second.assert_rows(cell, "a").await;
        }
    });
}

/// Leave the lease of `node`, dead for long, whose log waits for a follower
/// that is gone for good.
async fn dead_with_a_lost_follower(store: &Store) {
    let bucket = celld::dev::open_local_bucket(&store.0).unwrap();
    let record = serde_json::json!({
        "node": "node", "addr": "127.0.0.1:1", "expires_ms": 1,
        "ownership_index_generation": "g1",
        "log": { "state": "open", "epoch": 1, "ensemble": ["gone"],
                 "tiered": 0, "active": true },
    });
    let record = serde_json::to_vec(&record).unwrap();
    bucket.put("nodes/node.json", record).await.unwrap();
}

/// The time in which the store fails does not count, but the rest does, so the
/// wait for a follower that is gone ends with a store that mostly works.
#[test]
fn a_node_behind_a_flapping_store_gives_up_on_a_lost_follower() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        dead_with_a_lost_follower(&store).await;
        let env = [("CELLD_TTL_MS", "5000")];
        let (child, log) = Node::spawn(root.path(), "node", &env);
        logged_within(&log, "1 member(s) undecided", 30).await;
        let started = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_secs(8)).await;
            if store.count("%log/node/g1.e1.loss.json") == 1 {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(90));
            store.go_away();
            tokio::time::sleep(Duration::from_secs(3)).await;
            store.come_back();
        }
        assert!(started.elapsed() > Duration::from_secs(20));
        Node::ready(child, log).await;
    });
}

/// A supervisor, or a probe that is shorter than the grace, kills a node while
/// it waits for a follower that is gone for good. The next start must go on
/// with the wait, or the node never runs again.
#[test]
fn a_node_that_is_killed_while_it_waits_for_a_follower_starts_in_the_end() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        dead_with_a_lost_follower(&store).await;

        // The shortest grace, 20 seconds, needs a lease under 7.
        let env = [("CELLD_TTL_MS", "5000")];
        for start in 1.. {
            let (mut child, log) = Node::spawn(root.path(), "node", &env);
            logged_within(&log, "node/g1", 30).await;
            tokio::time::sleep(Duration::from_secs(7)).await;
            child.kill().await.unwrap();
            let log = log.lock().unwrap().clone();
            if log.contains("celld listening on ") {
                assert!(start > 2, "the node did not wait: {log}");
                break;
            }
            assert!(log.contains("1 member(s) undecided"), "{log}");
            assert!(start < 8, "{log}");
        }
        assert_eq!(store.count("%log/node/g1.e1.loss.json"), 1);
    });
}

/// The first process of a container ignores a signal that it does not handle,
/// so a node that starts has to handle a stop signal itself.
#[test]
fn a_stop_signal_ends_a_node_that_waits_for_the_store() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        store.go_away();
        let env = [("CELLD_BUCKET_WAIT_S", "60")];
        let (mut child, log) = Node::spawn(root.path(), "node", &env);
        logged_within(&log, "awaiting_bucket", 30).await;
        let pid = child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
        let status = status.unwrap().unwrap();
        // The default action of the signal would leave no exit code.
        assert_eq!(status.code(), Some(0), "{status}");
    });
}

/// The node took the connection, and nobody served it until the exit, which waits a
/// quarter of a second for such ones.
const HELD: u16 = 0;
/// The connection came between the last look of the node at its queue and the close of
/// its listener. The kernel ends it at once, and no node can answer it. The machine can
/// stop the process just there, and then several come.
const TOO_LATE: u16 = 1;

/// No client was left without an answer, but for one each that came too late.
fn assert_answered(answers: &BTreeMap<u16, usize>, clients: usize) {
    let count = |kind| answers.get(&kind).copied().unwrap_or_default();
    assert_eq!(count(HELD), 0, "nobody served them: {answers:?}");
    assert!(count(TOO_LATE) <= clients, "cut off: {answers:?}");
}

/// Send requests to `address` one after another, each on a connection of its
/// own, until the task is aborted. Count the answers by their status, and the
/// connections that ended without one as [`HELD`] or [`TOO_LATE`].
async fn ask(address: String, answers: Arc<Mutex<BTreeMap<u16, usize>>>) {
    loop {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let Ok(mut stream) = TcpStream::connect(&address).await else {
            continue;
        };
        let request = format!("GET /0 HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\n\r\n");
        let mut reply = Vec::new();
        let began = Instant::now();
        let _ = stream.write_all(request.as_bytes()).await;
        let _ = stream.read_to_end(&mut reply).await;
        let without = match began.elapsed() < Duration::from_millis(100) {
            true => TOO_LATE,
            false => HELD,
        };
        let status = String::from_utf8_lossy(&reply)
            .split(' ')
            .nth(1)
            .map_or(without, |status| status.parse().unwrap());
        *answers.lock().unwrap().entry(status).or_default() += 1;
    }
}

/// Clients come to a node that stops for as long as its address leads to it.
/// It refuses them until it exits, also while it makes its last writes durable:
/// a client that is cut off cannot know that its request never ran.
#[test]
fn a_node_that_stops_refuses_requests_until_it_exits() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let answers = Arc::<Mutex<BTreeMap<u16, usize>>>::default();
        for turn in 0..4 {
            let node = Node::start(root.path(), &format!("n{turn}")).await;
            let clients: Vec<_> = (0..12)
                .map(|_| tokio::spawn(ask(node.address.clone(), answers.clone())))
                .collect();
            tokio::time::sleep(Duration::from_millis(300)).await;
            node.stop().await;
            for client in clients {
                client.abort();
            }
        }
        let answers = answers.lock().unwrap();
        assert!(
            answers[&503] > 0,
            "nobody came while it stopped: {answers:?}"
        );
        assert_answered(&answers, 12);
    });
}

/// Clients of a node, each on its own connections, and the answers they got.
struct Clients {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    answers: Arc<Mutex<BTreeMap<u16, usize>>>,
}

impl Clients {
    fn of(node: &Node) -> Self {
        Self::later(node, Duration::ZERO)
    }

    /// Clients that come after this time.
    fn later(node: &Node, after: Duration) -> Self {
        let answers = Arc::<Mutex<BTreeMap<u16, usize>>>::default();
        let client = || {
            let asks = ask(node.address.clone(), answers.clone());
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                asks.await;
            })
        };
        let tasks = (0..4).map(|_| client()).collect();
        Self { tasks, answers }
    }

    /// The node is gone. It refused these clients for all the time of `least`,
    /// and cut nobody off.
    fn assert_refused(self, least: usize) {
        let clients = self.tasks.len();
        for task in self.tasks {
            task.abort();
        }
        let answers = self.answers.lock().unwrap();
        let count = |status| answers.get(&status).copied().unwrap_or_default();
        assert!(count(503) > least, "{answers:?}");
        assert_answered(&answers, clients);
    }
}

/// A request that was accepted before the stop waits for an alarm, and both end
/// well. The clients that come meanwhile are refused at once.
#[test]
fn a_stop_that_waits_for_an_alarm_refuses_and_answers_what_it_accepted() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_SHUTDOWN_TOTAL_MS", "40000")];
        let node = Node::start_with(root.path(), "node", &env).await;
        let url = format!("http://{}/1?alarm", node.address);
        let accepted = tokio::spawn(node.client.get(url).send());
        // An object that starts only in the stop gets no alarm any more.
        node.wait_for("cell runtime published").await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let clients = Clients::of(&node);
        let began = Instant::now();
        let log = node.stop().await;
        let took = began.elapsed();
        let accepted = accepted.await.unwrap().unwrap();
        assert_eq!(accepted.status(), 200, "{log}");
        assert_eq!(accepted.text().await.unwrap(), "the alarm ended");
        assert!(took > Duration::from_secs(3), "{took:?}: {log}");
        clients.assert_refused(100);
    });
}

/// The stop waits for the lease of a dead leader and recovers its log. The
/// clients are refused all that time.
#[test]
fn a_stop_that_recovers_a_dead_log_refuses_requests() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (store, second, promised) = dead_leader(root.path(), &POD).await;
        // One that came before would wait for a node that takes the cell of the dead one.
        let clients = Clients::later(&second, Duration::from_millis(500));
        let (log, took) = stop_pod(root.path(), "second", second).await;
        assert!(took > Duration::from_secs(3), "{took:?}: {log}");
        clients.assert_refused(100);
        let third = Node::start_with(root.path(), "third", &POD).await;
        for cell in promised {
            third.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// Every time a cell comes to memory it opens an epoch, and its owner deletes
/// the old ones while the cell stays there. Under bundles its own epoch is not
/// listed before a fold, so the pass that queues the fold also waits for it. A
/// visit of a few seconds has to be enough: many cells never get a longer one.
#[test]
fn a_short_visit_deletes_the_epochs_that_no_restore_needs() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let path = root.path();
        let epoch = |epoch| store.count(&format!("%cells/%/ltx/e{epoch}/%"));
        // The first turn of a cell must find something to delete, so the epochs are
        // there before the nodes that delete them.
        let env = [&[("CELLD_IDLE_EVICT_S", "4")], &KEEP_FOLLOWER[..]].concat();
        let (first, second) = tokio::join!(
            Node::start_with(path, "first", &env),
            Node::start_with(path, "second", &env)
        );
        first.wait_for("fleet acks enabled").await;
        for visit in 1..=4 {
            let reply = first.get(&format!("/0?put={visit}")).await.unwrap();
            assert_eq!(reply.0, 200, "{}", reply.1);
            tokio::time::sleep(Duration::from_secs(12)).await;
            assert!(epoch(visit) > 0, "visit {visit} is not over");
        }
        assert!(epoch(1) > 0 && epoch(2) > 0 && epoch(3) > 0);
        tokio::join!(
            stop_pod(root.path(), "first", first),
            stop_pod(root.path(), "second", second)
        );

        let env = [&[("CELLD_LTX_RETENTION_SECS", "1")], &env[..]].concat();
        let (first, _second) = tokio::join!(
            Node::start_with(path, "first", &env),
            Node::start_with(path, "second", &env)
        );
        first.wait_for("fleet acks enabled").await;
        assert_eq!(first.get("/0?put=5").await.unwrap().0, 200);
        // It stays for as long as an idle time of ten seconds gives it.
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            first.assert_rows(0, "1,2,3,4,5").await;
            if epoch(1) + epoch(2) + epoch(3) == 0 {
                break;
            }
        }
        assert_eq!((epoch(1), epoch(2), epoch(3)), (0, 0, 0));
        tokio::time::sleep(Duration::from_secs(12)).await;
        first.assert_rows(0, "1,2,3,4,5").await;
    });
}

/// A supervisor restarts a node later after each exit. A node that waits for
/// the store itself is there as soon as the store is.
#[test]
fn a_node_that_starts_without_the_store_waits_for_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        store.go_away();
        let env = [("CELLD_BUCKET_WAIT_S", "60")];
        let (child, log) = Node::spawn(root.path(), "node", &env);
        logged_within(&log, "awaiting_bucket", 30).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        store.come_back();
        let node = Node::ready(child, log).await;
        assert!(node.logged("bucket_answers"));
        assert_eq!(node.get("/0?put=a").await.unwrap().0, 200);
    });
}

/// A whole fleet stops when its app falls asleep. Each node releases its cells
/// in the bucket, and then nobody is there to take them.
#[test]
fn a_fleet_that_stops_together_does_not_wait_for_a_successor() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        // Fewer releases than cells: a batch that waits holds back the rest.
        let env = [&LONG_WAITS[..], &[("CELLD_RELEASES", "8")]].concat();
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        second.wait_for("fleet acks enabled").await;
        for cell in 0..2 * CELLS {
            let node = if cell < CELLS { &first } else { &second };
            let reply = node.get(&format!("/{cell}?put=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }

        let began = Instant::now();
        let (one, two) = tokio::join!(first.stop(), second.stop());
        let both = began.elapsed();
        for log in [&one, &two] {
            assert!(!log.contains("shutdown_handoff_stalled"), "{both:?}\n{log}");
        }
        assert!(both < NO_WAIT, "{both:?}");

        // A node that is alone has nobody to wait for either.
        let third = start("third").await;
        for cell in 0..2 * CELLS {
            third.assert_rows(cell, "a").await;
        }
        let began = Instant::now();
        let log = third.stop().await;
        let alone = began.elapsed();
        assert!(
            !log.contains("shutdown_handoff_stalled"),
            "{alone:?}\n{log}"
        );
        assert!(alone < NO_WAIT, "{alone:?}");

        let fourth = start("fourth").await;
        for cell in 0..2 * CELLS {
            fourth.assert_rows(cell, "a").await;
        }
    });
}

/// The last node stops while another one starts. It can give up before the new
/// one is ready, and the new one then takes the cells from the bucket.
#[test]
fn a_node_that_starts_while_the_last_one_stops_finds_every_cell() {
    run(async {
        let stop_during_start = async |delay_ms: u64| {
            let root = tempfile::tempdir().unwrap();
            let store = deploy(root.path()).await;
            let env = [&LONG_WAITS[..], &[("CELLD_RELEASES", "8")]].concat();
            let first = Node::start_with(root.path(), "first", &env).await;
            for cell in 0..CELLS {
                let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
                assert_eq!(reply, (200, "a".into()));
            }
            let began = Instant::now();
            let stop = async {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                first.stop().await
            };
            let start = Node::start_with(root.path(), "second", &env);
            let (log, second) = tokio::join!(stop, start);
            let took = began.elapsed();
            assert!(!log.contains("shutdown_handoff_stalled"), "{took:?}\n{log}");
            assert!(took < NO_WAIT, "{took:?}\n{log}");
            assert_eq!(store.owned_by("first"), 0, "{log}");
            for cell in 0..CELLS {
                second.assert_rows(cell, "a").await;
            }
        };
        tokio::join!(
            stop_during_start(0),
            stop_during_start(250),
            stop_during_start(700)
        );
    });
}

/// A peer that hangs, or a stranger that has the address of one that is gone,
/// counts as somebody until the lease ends. Then the donor gives up, and no
/// record names it, also not of the cells behind the first batch.
#[test]
fn a_donor_releases_every_record_behind_a_peer_that_does_not_answer() {
    run(async {
        let stop_beside = async |hangs: bool| {
            let root = tempfile::tempdir().unwrap();
            let store = deploy(root.path()).await;
            let env = [
                ("CELLD_SHUTDOWN_TOTAL_MS", "40000"),
                ("CELLD_RELEASES", "8"),
            ];
            let start = |name| Node::start_with(root.path(), name, &env);
            let (first, second) = tokio::join!(start("first"), start("second"));
            first.wait_for("fleet acks enabled").await;
            for cell in 0..CELLS {
                let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
                assert_eq!(reply, (200, "a".into()));
            }
            let signal = async |signal: &str| {
                let pid = second.child.id().unwrap().to_string();
                let kill = Command::new("kill").args([signal, &pid]).status().await;
                assert!(kill.unwrap().success());
            };
            let mut stranger = None;
            if hangs {
                second.freeze(&store).await;
            } else {
                let address = store.text("nodes/second.json", "$.addr");
                signal("-KILL").await;
                let listener = loop {
                    match tokio::net::TcpListener::bind(&address).await {
                        Ok(listener) => break listener,
                        Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                    }
                };
                stranger = Some(tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    loop {
                        let (mut peer, _) = listener.accept().await.unwrap();
                        let _ = peer.read(&mut [0; 4096]).await;
                        let answer = "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                        let _ = peer.write_all(answer.as_bytes()).await;
                    }
                }));
            }
            let began = Instant::now();
            let log = first.stop().await;
            let stopped = began.elapsed();
            assert!(
                !log.contains("shutdown_handoff_stalled"),
                "{stopped:?}\n{log}"
            );
            assert_eq!(
                store.owned_by("first"),
                0,
                "hangs: {hangs}, {stopped:?}\n{log}"
            );
            if let Some(stranger) = stranger {
                stranger.abort();
            } else {
                signal("-CONT").await;
            }
            let third = start("third").await;
            for cell in 0..CELLS {
                third.assert_rows(cell, "a").await;
            }
        };
        tokio::join!(stop_beside(true), stop_beside(false));
    });
}

/// Two nodes leave at once, and a new one is there. The first is gone, with its address,
/// but its lease still lives and says that it leaves. The second one has no reason to ask
/// it before the new one: it would wait five seconds for the answer.
#[test]
fn a_donor_offers_no_cell_to_a_node_that_has_left() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let start = |name| Node::start(root.path(), name);
        let (donor, new) = tokio::join!(start("donor"), start("new"));
        for cell in 0..CELLS {
            let node = [&donor, &new][cell % 2];
            let reply = node.get(&format!("/{cell}?put=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }
        assert!(store.owned_by("donor") > 0);

        // Nobody ever accepts a connection here, as at the address of a pod that is gone.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bucket = celld::dev::open_local_bucket(&store.0).unwrap();
        let (lease, _) = bucket.get("nodes/new.json").await.unwrap().unwrap();
        let mut lease: serde_json::Value = serde_json::from_slice(&lease).unwrap();
        lease["node"] = "left".into();
        lease["addr"] = silent.local_addr().unwrap().to_string().into();
        let expires_ms = lease["expires_ms"].as_u64().unwrap();
        lease["expires_ms"] = (expires_ms + 60_000).into();
        lease["load"]["draining"] = true.into();
        lease["load"]["resident_cells"] = 0.into();
        lease.as_object_mut().unwrap().remove("log");
        let lease = serde_json::to_vec(&lease).unwrap();
        bucket.put("nodes/left.json", lease).await.unwrap();

        let log = donor.stop().await;
        assert!(!log.contains("cell_handoff_unanswered"), "{log}");
        assert!(log.contains("cell_handoff_accepted"), "{log}");
        assert_eq!(store.owned_by("donor"), 0, "{log}");
        for cell in 0..CELLS {
            new.assert_rows(cell, "a").await;
        }
    });
}

/// The host of a removed node answers nothing until its lease is over, and a
/// node that starts in that time must not take it for a follower.
#[test]
fn a_node_that_does_not_answer_is_no_follower() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        // The backstop leaves the time for a write to be held. The lease lasts
        // for as long as the node is silent, also on a slow machine: a node that
        // wakes up after its lease ends itself, and nobody is left for the pair.
        let env = [
            ("CELLD_LOG_EVICT_BACKSTOP_MS", "8000"),
            ("CELLD_TTL_MS", "60000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let gone = start("gone").await;
        let pid = gone.child.id().unwrap().to_string();
        let signal = |how: &'static str| {
            let pid = pid.clone();
            async move {
                let done = Command::new("kill").args([how, &pid]).status().await;
                assert!(done.unwrap().success());
            }
        };
        // It stays, with its lease and its port, and answers nothing.
        gone.freeze(&store).await;
        let node = start("node").await;
        let began = Instant::now();
        let mut slowest = Duration::ZERO;
        while began.elapsed() < Duration::from_secs(6) {
            let wrote = Instant::now();
            let reply = node.get("/0?put=a").await.unwrap();
            assert_eq!(reply.0, 200, "{}", reply.1);
            slowest = slowest.max(wrote.elapsed());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Behind a follower that is silent it would be the eight seconds of the backstop.
        assert!(slowest < Duration::from_secs(4), "{slowest:?}");

        // It answers again, and the pair works as before.
        signal("-CONT").await;
        node.wait_for("fleet acks enabled").await;
        assert_eq!(node.get("/0?put=b").await.unwrap().0, 200);
    });
}

/// A request to a cell of a node that is silent for longer than a signature
/// between nodes is valid. The node reads it when it goes on, and answers it.
#[test]
fn a_request_outlasts_the_silence_of_the_owner() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [
            ("CELLD_TTL_MS", "300000"),
            ("CELLD_OPERATION_DEADLINE_MS", "300000"),
            ("CELLD_LOG_EVICT_BUDGET_MS", "120000"),
            ("CELLD_LOG_EVICT_BACKSTOP_MS", "120000"),
        ];
        let owner = Node::start_with(root.path(), "owner", &env).await;
        assert_eq!(owner.get("/0?put=a").await.unwrap().0, 200);
        let node = Node::start_with(root.path(), "node", &env).await;
        let pid = owner.child.id().unwrap().to_string();
        let signal = |how: &'static str| {
            let done = Command::new("kill").args([how, &pid]).status();
            async move { assert!(done.await.unwrap().success()) }
        };

        owner.freeze(&store).await;
        let client = reqwest::Client::builder().no_proxy();
        // On Linux reqwest gives up a connection that takes no data for 30 seconds.
        #[cfg(target_os = "linux")]
        let client = client.tcp_user_timeout(None);
        let client = client.build().unwrap();
        // The first is small, and the second crosses the nodes as a stream.
        let calls = [0, 2 << 20].map(|bytes| {
            let url = format!("http://{}/0?put=b", node.address);
            client.post(url).body(vec![0; bytes]).send()
        });
        let calls = tokio::spawn(futures_util::future::join_all(calls));
        tokio::time::sleep(Duration::from_secs(33)).await;
        assert!(!calls.is_finished());
        signal("-CONT").await;
        for reply in calls.await.unwrap() {
            let reply = reply.unwrap();
            let status = reply.status();
            assert_eq!(status, 200, "{}", reply.text().await.unwrap());
        }
        owner.assert_rows(0, "a,b,b").await;
    });
}

/// Write to every cell through `leader` while the bucket takes no rows, so
/// that each write is in the log of `leader` and on its follower alone. The
/// bucket is no proof here, so only a success is a promise.
async fn promise_through_the_log(store: &Store, leader: &Node) -> Vec<usize> {
    store.refuse_rows();
    let mut promised = Vec::new();
    for cell in 0..CELLS {
        let reply = leader.get(&format!("/{cell}?put=a")).await.unwrap();
        if reply.0 == 200 {
            promised.push(cell);
        }
    }
    assert!(promised.len() > CELLS / 2, "only {promised:?} were written");
    assert_eq!(store.count("%.ltx%"), 0);
    promised
}

/// The first node acknowledged writes that only the second one has, and dies.
/// The bucket works again.
async fn dead_leader(root: &Path, env: &[(&str, &str)]) -> (Store, Node, Vec<usize>) {
    let store = deploy(root).await;
    let start = |name| Node::start_with(root, name, env);
    let (first, second) = tokio::join!(start("first"), start("second"));
    first.wait_for("fleet acks enabled").await;
    second.wait_for("fleet acks enabled").await;
    let promised = promise_through_the_log(&store, &first).await;
    first.kill().await;
    store.accept_rows();
    (store, second, promised)
}

/// Stop a pod, which takes its disk with it. Returns its log and how long the
/// stop took.
async fn stop_pod(root: &Path, name: &str, node: Node) -> (String, Duration) {
    let started = Instant::now();
    let log = node.stop().await;
    let took = started.elapsed();
    std::fs::remove_dir_all(root.join(name)).unwrap();
    (log, took)
}

/// A slow test machine must not evict the only follower. The stop bound is the
/// default one.
const POD: [(&str, &str); 2] = [
    ("CELLD_LOG_EVICT_BACKSTOP_MS", "30000"),
    ("CELLD_SHUTDOWN_TOTAL_MS", "40000"),
];

/// A pod dies without a drain and the rolling update goes on: its successor
/// has another name and an empty disk, and as soon as that one is ready, the
/// other pod is stopped too. It held the last copy of the dead pod's writes.
/// The successor is not ready before the bucket has them.
#[test]
fn a_new_pod_is_not_ready_while_a_dead_log_needs_another_pod() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (store, second, promised) = dead_leader(root.path(), &POD).await;
        let third = Node::start_with(root.path(), "third", &POD).await;
        // No drain of the second one: its disk goes at once.
        second.kill().await;
        std::fs::remove_dir_all(root.path().join("second")).unwrap();
        for cell in promised {
            third.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0);
    });
}

/// Two nodes of which the first packs a large transaction for as long as the test wants. Each
/// cell has the row "a" from before it, and "b" from meanwhile, all confirmed.
async fn writes_beside_a_long_packing(
    root: &Path,
    large: &str,
    env: &[(&str, &str)],
) -> (Node, Node) {
    let barrier = root.join("packed");
    let held = [("CELLD_TEST_PACKING_BARRIER", barrier.to_str().unwrap())];
    let env = [&POD[..], &held[..], env].concat();
    let (first, second) = tokio::join!(
        Node::start_with(root, "first", &env),
        Node::start_with(root, "second", &POD)
    );
    first.wait_for("fleet acks enabled").await;
    second.wait_for("fleet acks enabled").await;
    for cell in 0..CELLS {
        let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
        assert_eq!(reply, (200, "a".into()));
    }
    let url = format!("http://{}/{large}", first.address);
    drop(tokio::spawn(first.client.get(url).send()));
    let began = Instant::now();
    while !barrier.with_extension("held").exists() {
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "nothing is packed: {}",
            first.log.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for cell in 0..CELLS {
        let path = format!("/{cell}?put=b");
        // Up to ds.6 it waited for the packing. Now it takes some 100 ms. When a round has
        // begun with the large cell just before its commit, no round goes until the packing
        // ends, and the next bundle proves the write, or the one after: 2 or 4 seconds.
        let reply = tokio::time::timeout(Duration::from_secs(5), first.get(&path)).await;
        let Ok(reply) = reply else {
            let log = first.log.lock().unwrap();
            panic!("a small write waits for the packing: {log}");
        };
        let reply = reply.unwrap();
        assert_eq!(reply, (200, "a,b".into()));
    }
    (first, second)
}

/// Both nodes die with their disks, and another one has what the bucket has.
async fn assert_all_in_the_bucket(root: &Path, first: Node, second: Node) {
    tokio::join!(first.kill(), second.kill());
    for name in ["first", "second"] {
        std::fs::remove_dir_all(root.join(name)).unwrap();
    }
    let third = Node::start_with(root, "third", &POD).await;
    for cell in 0..CELLS {
        third.assert_rows(cell, "a,b").await;
    }
}

/// Both pods of a pair die at once, with their disks, while one packs a large transaction. A
/// bundle goes to the bucket every two seconds, and a packing does not hold it up: the small
/// writes from some seconds before are there.
#[test]
fn a_pair_that_dies_beside_a_long_packing_loses_no_older_write() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let _store = deploy(root.path()).await;
        let nodes = writes_beside_a_long_packing(root.path(), "large?mb=8", &[]).await;
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_all_in_the_bucket(root.path(), nodes.0, nodes.1).await;
    });
}

/// The same when the bundle has begun with the cell of the large transaction before the
/// commit, so that nothing showed that its packing would take long.
#[test]
fn a_bundle_that_has_begun_with_a_large_write_keeps_no_other_back() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let _store = deploy(root.path()).await;
        let met = root.path().join("met");
        let env = [("CELLD_TEST_BUNDLE_BEFORE_COMMIT", met.to_str().unwrap())];
        // A second after its first commit the cell asks for a proof, and a bundle comes every
        // two seconds.
        let large = "large?mb=8&open=5";
        let (first, second) = writes_beside_a_long_packing(root.path(), large, &env).await;
        assert!(met.exists(), "no bundle came during the transaction");
        first.wait_for("bundle_leaves_a_cell").await;
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_all_in_the_bucket(root.path(), first, second).await;
    });
}

/// A node packs a large transaction, and meanwhile its small writes are confirmed by the
/// follower alone until a bundle brings them to the bucket. The follower is told to stop, and
/// takes its disk with it. Then the leader dies too, still packing. Nothing that was
/// confirmed is missing.
#[test]
fn a_follower_that_stops_beside_a_long_packing_takes_no_write_along() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let _store = deploy(root.path()).await;
        let barrier = root.path().join("packed");
        let held = [("CELLD_TEST_PACKING_BARRIER", barrier.to_str().unwrap())];
        let env = [&POD[..], &held[..]].concat();
        let (first, second) = tokio::join!(
            Node::start_with(root.path(), "first", &env),
            Node::start_with(root.path(), "second", &POD)
        );
        first.wait_for("fleet acks enabled").await;
        second.wait_for("fleet acks enabled").await;
        for cell in 0..CELLS {
            let reply = first.get(&format!("/{cell}?put=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }

        // The first row of the large object goes to the bucket before. Under the packing it
        // could not, and the follower would be right to wait for it with its copy.
        first.get("/large").await.unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        first.all_in_the_bucket().await;
        let url = format!("http://{}/large?mb=8", first.address);
        let large = tokio::spawn(first.client.get(url).send());
        let began = Instant::now();
        while !barrier.with_extension("held").exists() {
            assert!(
                began.elapsed() < Duration::from_secs(60),
                "nothing is packed: {}",
                first.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for cell in 0..CELLS {
            let path = format!("/{cell}?put=b");
            let reply = tokio::time::timeout(Duration::from_secs(5), first.get(&path)).await;
            let reply = reply.expect("a small write waits for the packing").unwrap();
            assert_eq!(reply, (200, "a,b".into()));
        }

        let (log, took) = stop_pod(root.path(), "second", second).await;
        assert!(
            !log.contains("shutdown_leaves_the_last_copy"),
            "{took:?}: {log}\nThe leader: {}",
            first.log.lock().unwrap()
        );
        first.kill().await;
        std::fs::remove_dir_all(root.path().join("first")).unwrap();
        large.abort();

        let third = Node::start_with(root.path(), "third", &POD).await;
        for cell in 0..CELLS {
            third.assert_rows(cell, "a,b").await;
        }
    });
}

/// Nobody waits for the readiness of the successor: the stop itself recovers
/// the log of the dead pod before it takes the last copy away.
#[test]
fn a_pod_that_stops_recovers_the_dead_log_that_needs_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (store, second, promised) = dead_leader(root.path(), &POD).await;
        let ungated = [&POD[..], &[("CELLD_READY_FLEET_GATE_MS", "0")]].concat();
        let third = Node::start_with(root.path(), "third", &ungated).await;
        let (log, took) = stop_pod(root.path(), "second", second).await;
        assert!(took < Duration::from_secs(30), "{took:?}: {log}");
        for cell in promised {
            third.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// A request that never ends keeps its cell on the pod for a while. That must not
/// keep the pod from the recovery: the lease of the dead pod outlives the time that
/// the request gets, and ends within the bound of the stop.
#[test]
fn a_pod_whose_request_hangs_still_recovers_the_dead_log() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        // The request gets 15 seconds of these.
        let env = [POD[0], ("CELLD_SHUTDOWN_TOTAL_MS", "24000")];
        let (store, second, promised) = dead_leader(root.path(), &env).await;
        let hanging = format!("http://{}/hanging?hang", second.address);
        let client = second.client.clone();
        let request = tokio::spawn(async move { client.get(hanging).send().await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        store.end_lease("first", 17_000);
        let (log, took) = stop_pod(root.path(), "second", second).await;
        request.abort();
        assert!(!log.contains("shutdown_handoff_stalled"), "{log}");
        assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");
        assert!(took < Duration::from_secs(24), "{took:?}: {log}");

        let third = Node::start_with(root.path(), "third", &env).await;
        for cell in promised {
            third.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// The handoff begins, but the bucket takes the release of no cell. The stop
/// gives up on the cells after a while, and not on the dead pod's log.
#[test]
fn a_pod_whose_handoff_stalls_still_recovers_the_dead_log() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        // The handoff may make no progress for 15 seconds of these.
        let env = [POD[0], ("CELLD_SHUTDOWN_TOTAL_MS", "24000")];
        let (store, second, promised) = dead_leader(root.path(), &env).await;
        let reply = second.get("/stuck?put=a").await.unwrap();
        assert_eq!(reply, (200, "a".into()));
        assert_eq!(store.owned_by("second"), 1);
        store.execute(
            "CREATE TRIGGER refuse_release BEFORE INSERT ON objects
             WHEN NEW.key IN (SELECT key FROM objects WHERE key LIKE '%cells/%/own.json'
                              AND json_extract(CAST(body AS TEXT), '$.node') = 'second')
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
        );
        store.end_lease("first", 18_000);
        let (log, took) = stop_pod(root.path(), "second", second).await;
        store.execute("DROP TRIGGER refuse_release");
        assert!(log.contains("shutdown_handoff_stalled"), "{log}");
        assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");
        assert!(took < Duration::from_secs(24), "{took:?}: {log}");

        let third = Node::start_with(root.path(), "third", &env).await;
        for cell in promised {
            third.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// The pod waits for the end of a dead pod's lease, but its own cells are gone.
/// Another one that stops now must not wait for its turn as long.
#[test]
fn a_pod_that_recovers_a_dead_log_does_not_hold_up_another_stop() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (store, second, _) = dead_leader(root.path(), &POD).await;
        let ungated = [&POD[..], &[("CELLD_READY_FLEET_GATE_MS", "0")]].concat();
        let third = Node::start_with(root.path(), "third", &ungated).await;
        store.end_lease("first", 15_000);
        let (client, public) = (
            second.client.clone(),
            format!("http://{}/0", second.address),
        );
        let ((log, recovering), (other, took), refused) = tokio::join!(
            stop_pod(root.path(), "second", second),
            async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                stop_pod(root.path(), "third", third).await
            },
            async {
                tokio::time::sleep(Duration::from_secs(9)).await;
                client.get(public).send().await.map(|reply| reply.status())
            }
        );
        // It has no cell any more, but it still answers.
        assert_eq!(refused.unwrap(), 503, "{log}");
        assert!(
            recovering > Duration::from_secs(12),
            "{recovering:?}: {log}"
        );
        assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");
        assert!(other.contains("drain_token_acquired"), "{other}");
        assert!(took < Duration::from_secs(8), "{took:?}: {other}");
    });
}

/// The same, but the pod keeps running and only its container is restarted, as
/// after an out-of-memory kill. The new process answers for its node while it
/// waits to recover its own log, and it needs the other pod for that.
#[test]
fn a_pod_that_stops_waits_for_a_leader_that_restarts() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let (store, second, promised) = dead_leader(root.path(), &POD).await;
        let (first, (log, _)) = tokio::join!(
            Node::start_with(root.path(), "first", &POD),
            stop_pod(root.path(), "second", second)
        );
        for cell in promised {
            first.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// Both containers were killed, and that of the follower starts again on its
/// disk. A stop signal comes before it serves. Returns the promised cells, the log
/// of the follower, and how long it took to leave, with its disk.
async fn follower_stopped_during_its_start(
    root: &Path,
    env: &[(&str, &str)],
) -> (Store, Vec<usize>, String, Duration) {
    let (store, second, promised) = dead_leader(root, &POD).await;
    second.kill().await;
    // The start waits until this lease is over.
    store.end_lease("second", 8_000);
    let (child, log) = Node::spawn(root, "second", env);
    logged_within(&log, "host_runtime", 30).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!log.lock().unwrap().contains("celld listening on "));
    let (log, took) = stop_starting_pod(root, "second", child, &log).await;
    (store, promised, log, took)
}

async fn stop_starting_pod(
    root: &Path,
    name: &str,
    mut child: Child,
    log: &Mutex<String>,
) -> (String, Duration) {
    let started = Instant::now();
    let pid = child.id().unwrap().to_string();
    let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(kill.unwrap().success());
    let status = child.wait().await.unwrap();
    let took = started.elapsed();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let log = log.lock().unwrap().clone();
    eprintln!("left after {took:?}");
    assert_eq!(status.code(), Some(0), "{log}");
    std::fs::remove_dir_all(root.join(name)).unwrap();
    (log, took)
}

/// A pod that is removed while its container starts again takes its disk along,
/// as any other. It has no cells to hand off, but it can hold the last copy of the
/// writes of a dead leader. Its address is a new one here, so it must not look for
/// its own disk at the address of its last lease.
#[test]
fn a_pod_that_stops_during_its_start_recovers_the_dead_log() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (store, promised, log, took) = follower_stopped_during_its_start(root, &POD).await;
        assert!(took < Duration::from_secs(30), "{took:?}: {log}");
        assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");
        assert!(!log.contains("celld listening on "), "{log}");
        let third = Node::start_with(root, "third", &POD).await;
        for cell in promised {
            third.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// The same, and the leader starts again too. It needs the other pod to recover
/// its own log, and that one leaves only when the log is complete.
#[test]
fn a_pod_that_stops_during_its_start_serves_a_leader_that_restarts() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (store, second, promised) = dead_leader(root, &POD).await;
        second.kill().await;
        let (child, log) = Node::spawn(root, "second", &POD);
        logged_within(&log, "host_runtime", 30).await;
        let (first, (log, _)) = tokio::join!(
            Node::start_with(root, "first", &POD),
            stop_starting_pod(root, "second", child, &log)
        );
        for cell in promised {
            first.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// The store does not answer, so the pod cannot know whether the log on its disk
/// is still needed. It asks until the bound of a stop, and says what it leaves.
#[test]
fn a_pod_that_stops_during_its_start_keeps_to_the_bound_of_a_stop() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (store, second, _) = dead_leader(root, &POD).await;
        second.kill().await;
        store.go_away();
        let env = [("CELLD_BUCKET_WAIT_S", "60")];
        let (child, log) = Node::spawn(root, "second", &env);
        logged_within(&log, "awaiting_bucket", 30).await;
        let (log, took) = stop_starting_pod(root, "second", child, &log).await;
        assert!(took > Duration::from_secs(7), "{took:?}: {log}");
        assert!(took < Duration::from_secs(12), "{took:?}: {log}");
        let line = (log.lines()).find(|line| line.contains("shutdown_leaves_the_last_copy"));
        assert!(line.is_some_and(|line| line.contains("first/")), "{log}");
    });
}

/// The disk does not tell which logs it holds. That is not a disk without one, so
/// the pod looks again until the bound of a stop.
#[test]
fn a_pod_that_stops_during_its_start_does_not_take_a_failed_look_for_an_empty_disk() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (store, second, _) = dead_leader(root, &POD).await;
        second.kill().await;
        store.go_away();
        // Every read of a link to itself fails.
        let logs = root.join("second/peerlog");
        std::fs::rename(&logs, root.join("second/away")).unwrap();
        std::os::unix::fs::symlink("peerlog", &logs).unwrap();
        let env = [("CELLD_BUCKET_WAIT_S", "60")];
        let (child, log) = Node::spawn(root, "second", &env);
        logged_within(&log, "awaiting_bucket", 30).await;
        let (log, took) = stop_starting_pod(root, "second", child, &log).await;
        assert!(took > Duration::from_secs(7), "{took:?}: {log}");
        assert!(took < Duration::from_secs(12), "{took:?}: {log}");
        let line = (log.lines()).find(|line| line.contains("shutdown_leaves_the_last_copy"));
        assert!(line.is_some_and(|line| line.contains("looked")), "{log}");
    });
}

/// The objects of a [`Store`] over the S3 protocol, for a node whose bucket must
/// be slow in one place and not in the others.
struct SlowS3 {
    endpoint: String,
    held: Arc<std::sync::atomic::AtomicUsize>,
}

impl SlowS3 {
    /// Never answer a request that `holds` picks by its method, its path with
    /// the query, and its body.
    fn serve(store: &Store, holds: fn(&str, &str, &str) -> bool) -> Self {
        Self::serve_late(store, holds, |_, _| Duration::ZERO)
    }

    /// Carry each other request out, and answer it after the time that `late` gives
    /// for its method and its path.
    fn serve_late(
        store: &Store,
        holds: fn(&str, &str, &str) -> bool,
        late: fn(&str, &str) -> Duration,
    ) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let held = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (database, holding) = (store.0.clone(), held.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (store, holding) = (Store(database.clone()), holding.clone());
                std::thread::spawn(move || {
                    let _ = answer_s3(&store, stream.unwrap(), holds, late, &holding);
                });
            }
        });
        Self { endpoint, held }
    }

    async fn holds_a_request(&self, log: &Mutex<String>) {
        let started = Instant::now();
        while self.held.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            let log = || log.lock().unwrap().clone();
            assert!(started.elapsed() < RECOVERY_LIMIT, "{}", log());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn env(&self) -> [(&str, &str); 4] {
        [
            ("S3_ENDPOINT", &self.endpoint),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", "id"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ]
    }
}

fn answer_s3(
    store: &Store,
    stream: std::net::TcpStream,
    holds: fn(&str, &str, &str) -> bool,
    late: fn(&str, &str) -> Duration,
    held: &std::sync::atomic::AtomicUsize,
) -> std::io::Result<()> {
    use std::io::{BufRead as _, Read as _, Write as _};
    let mut stream = std::io::BufReader::new(stream);
    let mut first = String::new();
    stream.read_line(&mut first)?;
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        stream.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            break;
        };
        headers.insert(name.to_ascii_lowercase(), value.to_owned());
    }
    let length = (headers.get("content-length")).map_or(0, |length| length.parse().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body)?;
    let mut words = first.split(' ');
    let (method, target) = (words.next().unwrap(), words.next().unwrap_or("/"));
    if holds(method, target, &String::from_utf8_lossy(&body)) {
        held.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Until the node has gone.
        let _ = stream.read(&mut [0]);
        return Ok(());
    }
    let url = reqwest::Url::parse(&format!("http://s3{target}")).unwrap();
    let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    // The names that this test meets need no other decoding.
    let path = url.path().replace("%3A", ":").replace("%3D", "=");
    let key = path
        .trim_start_matches("/celld-dev")
        .trim_start_matches('/');
    let (status, extra, answer) = match method {
        "GET" if query.contains_key("list-type") => {
            ("200 OK", String::new(), list_s3(store, &query))
        }
        "GET" | "HEAD" => read_s3(store, key, headers.get("range")),
        "PUT" => write_s3(store, key, &headers, &body),
        "DELETE" => {
            store.with(|db| db.execute("DELETE FROM objects WHERE key = ?1", [key]));
            ("204 No Content", String::new(), Vec::new())
        }
        _ => ("501 Not Implemented", String::new(), Vec::new()),
    };
    std::thread::sleep(late(method, target));
    let length = answer.len();
    let head = format!("HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n");
    let stream = stream.get_mut();
    stream.write_all(format!("{head}{extra}\r\n").as_bytes())?;
    if method != "HEAD" {
        stream.write_all(&answer)?;
    }
    Ok(())
}

type S3Answer = (&'static str, String, Vec<u8>);

fn http_date(ms: i64) -> String {
    httpdate::fmt_http_date(std::time::UNIX_EPOCH + Duration::from_millis(ms as u64))
}

fn read_s3(store: &Store, key: &str, range: Option<&String>) -> S3Answer {
    use rusqlite::OptionalExtension as _;
    let sql = "SELECT body, etag, modified_ms FROM objects WHERE key = ?1";
    let found = store.with(|db| {
        db.query_row(sql, [key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()
    });
    let Some((body, etag, modified_ms)): Option<(Vec<u8>, i64, i64)> = found else {
        return ("404 Not Found", String::new(), Vec::new());
    };
    let head = format!(
        "ETag: \"{etag}\"\r\nLast-Modified: {}\r\n",
        http_date(modified_ms)
    );
    let Some(range) = range else {
        return ("200 OK", head, body);
    };
    let (from, to) = range["bytes=".len()..].split_once('-').unwrap();
    let size = body.len();
    let (from, end) = match (from.parse::<usize>(), to.parse::<usize>()) {
        (Ok(from), Ok(to)) => (from, size.min(to + 1)),
        (Ok(from), Err(_)) => (from, size),
        (Err(_), last) => (size.saturating_sub(last.unwrap()), size),
    };
    let head = format!("{head}Content-Range: bytes {from}-{}/{size}\r\n", end - 1);
    ("206 Partial Content", head, body[from..end].to_vec())
}

fn write_s3(store: &Store, key: &str, headers: &BTreeMap<String, String>, body: &[u8]) -> S3Answer {
    let matches = headers.get("if-match").map(|etag| etag.trim_matches('"'));
    let creates = headers.contains_key("if-none-match");
    let now_ms = celld::ownership_store::now_ms() as i64;
    let etag: Option<i64> = store.with(|db| {
        let write =
            rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
        let mut etags = write.prepare("SELECT etag FROM objects WHERE key = ?1")?;
        let current = (etags.query_map([key], |row| row.get::<_, i64>(0))?).next();
        let current = current.transpose()?.map(|etag| etag.to_string());
        drop(etags);
        if (creates && current.is_some()) || (matches.is_some() && current.as_deref() != matches) {
            return Ok(None);
        }
        let etag = write.query_row(
            "UPDATE store_sequence SET next_etag = next_etag + 1 RETURNING next_etag - 1",
            [],
            |row| row.get(0),
        )?;
        write.execute(
            "INSERT OR REPLACE INTO objects(key, body, etag, modified_ms, attributes)
             VALUES (?1, ?2, ?3, ?4, '[]')",
            rusqlite::params![key, body, etag, now_ms],
        )?;
        write.commit()?;
        Ok(Some(etag))
    });
    match etag {
        Some(etag) => ("200 OK", format!("ETag: \"{etag}\"\r\n"), Vec::new()),
        None => ("412 Precondition Failed", String::new(), Vec::new()),
    }
}

fn list_s3(store: &Store, query: &BTreeMap<String, String>) -> Vec<u8> {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let after = query.get("start-after").cloned().unwrap_or_default();
    let sql = "SELECT key, etag, modified_ms, length(body) FROM objects
               WHERE substr(key, 1, length(?1)) = ?1 AND key > ?2 ORDER BY key";
    let objects: Vec<(String, i64, i64, i64)> = store.with(|db| {
        db.prepare(sql)?
            .query_map([&prefix, &after], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect()
    });
    let mut parents = std::collections::BTreeSet::new();
    let mut listed = String::new();
    for (key, etag, modified_ms, size) in objects {
        if query.contains_key("delimiter") {
            if let Some((child, _)) = key[prefix.len()..].split_once('/') {
                parents.insert(format!("{prefix}{child}/"));
                continue;
            }
        }
        let modified = std::time::UNIX_EPOCH + Duration::from_millis(modified_ms as u64);
        let modified = chrono::DateTime::<chrono::Utc>::from(modified).to_rfc3339();
        listed += &format!(
            "<Contents><Key>{key}</Key><LastModified>{modified}</LastModified>\
             <ETag>\"{etag}\"</ETag><Size>{size}</Size></Contents>"
        );
    }
    for parent in parents {
        listed += &format!("<CommonPrefixes><Prefix>{parent}</Prefix></CommonPrefixes>");
    }
    format!("<ListBucketResult><IsTruncated>false</IsTruncated>{listed}</ListBucketResult>")
        .into_bytes()
}

/// A pod starts again beside a leader that lives, so its own log holds nothing
/// up, and its bucket stops answering what `holds` picks. Then the leader dies,
/// whose writes only this pod has, and the pod is stopped.
async fn stopped_behind_a_slow_store(holds: fn(&str, &str, &str) -> bool) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let store = deploy(root).await;
    let start = |name| Node::start_with(root, name, &POD);
    let (first, second) = tokio::join!(start("first"), start("second"));
    first.wait_for("fleet acks enabled").await;
    second.wait_for("fleet acks enabled").await;
    let promised = promise_through_the_log(&store, &first).await;
    second.kill().await;
    store.end_lease("second", 0);

    let slow = SlowS3::serve(&store, holds);
    let address = free_address();
    let own = [
        ("CELLD_INTERNAL_ADDR", &address[..]),
        ("CELLD_SHUTDOWN_TOTAL_MS", "20000"),
    ];
    let env = [&POD[..1], &own, &slow.env()].concat();
    let (child, log) = Node::spawn(root, "second", &env);
    slow.holds_a_request(&log).await;
    first.kill().await;
    store.accept_rows();
    store.end_lease("first", 3_000);
    let asked = reqwest::Client::builder().no_proxy().build().unwrap();
    let asked = asked.get(format!("http://{address}/"));
    let answer = asked.timeout(Duration::from_secs(3)).send().await;
    let (log, took) = stop_starting_pod(root, "second", child, &log).await;

    let third = Node::start_with(root, "third", &POD).await;
    for cell in promised {
        third.assert_rows(cell, "a").await;
    }
    assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");
    assert!(took < Duration::from_secs(18), "{took:?}: {log}");
    assert!(answer.is_ok(), "{answer:?}: {log}");
}

/// The first look for due alarms can take as long as the bucket likes. The other
/// nodes reach this one meanwhile, and a stop does not wait for it.
#[test]
fn a_pod_that_stops_while_its_first_wake_scan_hangs_recovers_the_dead_log() {
    let holds = |method: &str, target: &str, _: &str| {
        method == "GET" && target.contains("list-type") && target.contains("wake%2Fentries")
    };
    run(stopped_behind_a_slow_store(holds));
}

/// The same while the bucket does not answer the first lease of the node.
#[test]
fn a_pod_that_stops_while_its_first_lease_hangs_recovers_the_dead_log() {
    let holds = |method: &str, target: &str, body: &str| {
        let lease = || serde_json::from_str::<serde_json::Value>(body).unwrap();
        method == "PUT"
            && target.contains("nodes/second.json")
            && lease()["expires_ms"].as_u64() > Some(celld::ownership_store::now_ms())
    };
    run(stopped_behind_a_slow_store(holds));
}

/// The leader lives and the bucket works, so a pod that starts again beside it can
/// leave as soon as the leader has recorded that it goes on without this pod.
#[test]
fn a_pod_that_stops_during_its_start_leaves_a_leader_that_lives_soon() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = deploy(root).await;
        let start = |name| Node::start_with(root, name, &POD);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        // Without an open log of its own, its next start waits for nothing.
        second.wait_for("fleet acks enabled").await;
        for cell in 0..CELLS {
            assert_eq!(first.get(&format!("/{cell}?put=a")).await.unwrap().0, 200);
        }
        second.kill().await;
        // The start waits until this lease is over.
        store.end_lease("second", 8_000);
        let (child, log) = Node::spawn(root, "second", &POD);
        logged_within(&log, "host_runtime", 30).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (log, took) = stop_starting_pod(root, "second", child, &log).await;
        assert!(!log.contains("celld listening on "), "{log}");
        assert!(took < Duration::from_secs(5), "{took:?}: {log}");
        for cell in 0..CELLS {
            first.assert_rows(cell, "a").await;
        }
    });
}

/// The lease of the dead pod outlives the stop bound, so nobody can recover its
/// log in time. The stop ends within its bound and names the session.
#[test]
fn a_stop_that_leaves_the_last_copy_behind_says_so() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let env = [POD[0], ("CELLD_SHUTDOWN_TOTAL_MS", "5000")];
        let (_store, second, _) = dead_leader(root.path(), &env).await;
        let (log, took) = stop_pod(root.path(), "second", second).await;
        assert!(took < Duration::from_secs(8), "{took:?}");
        let line = (log.lines()).find(|line| line.contains("shutdown_leaves_the_last_copy"));
        let names = |line: &str| line.contains("first/") && line.contains("Some(");
        assert!(line.is_some_and(names), "{log}");
    });
}

/// The same for the log of the node itself: the bucket takes no rows until the end,
/// so only its follower has them.
#[test]
fn a_stop_that_leaves_its_own_log_open_says_so() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [POD[0], ("CELLD_SHUTDOWN_TOTAL_MS", "5000")];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, _second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        promise_through_the_log(&store, &first).await;
        let log = first.stop().await;
        let line = (log.lines()).find(|line| line.contains("shutdown_leaves_the_last_copy"));
        let names = |line: &str| line.contains("first/") && line.contains("Some(");
        assert!(line.is_some_and(names), "{log}");
    });
}

/// A leader that lives has its rows only as long as it lives. While the bucket takes
/// none, a pod that stops stays and follows on, and the leader goes on to answer.
/// It leaves once the bucket has the rows, and then the leader can die too.
#[test]
fn a_pod_that_stops_waits_for_the_rows_of_a_leader_that_lives() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, &POD);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        let promised = promise_through_the_log(&store, &first).await;
        let stop = tokio::spawn(second.stop());
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(!stop.is_finished(), "the last copy went with the pod");
        first.wait_for("log_ensemble_resumed").await;
        let reply = first.get("/0?put=b").await.unwrap();
        assert_eq!((reply.0, &*reply.1), (200, "a,b"));
        assert_eq!(store.count("%.ltx%"), 0);

        store.accept_rows();
        let log = stop.await.unwrap();
        assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");
        first.kill().await;
        for name in ["first", "second"] {
            std::fs::remove_dir_all(root.path().join(name)).unwrap();
        }
        let third = start("third").await;
        for cell in promised {
            let rows = if cell == 0 { "a,b" } else { "a" };
            third.assert_rows(cell, rows).await;
        }
        assert_eq!(store.count("%.loss.json"), 0);
    });
}

/// With a bucket that works, a stop beside a leader that lives takes no longer than
/// one upload of the leader and one write of its record.
#[test]
fn a_pod_that_stops_beside_a_leader_that_lives_is_soon_gone() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let _store = deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, &POD);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        for cell in 0..CELLS {
            assert_eq!(first.get(&format!("/{cell}?put=a")).await.unwrap().0, 200);
        }
        let (log, took) = stop_pod(root.path(), "second", second).await;
        eprintln!("the stop took {took:?}");
        assert!(took < Duration::from_secs(3), "{took:?}: {log}");
        assert!(!log.contains("shutdown_leaves_the_last_copy"), "{log}");

        // A clean stop seals the log, so the next pod is ready at once.
        let third = start("third").await;
        let (log, took) = stop_pod(root.path(), "first", first).await;
        eprintln!("the stop took {took:?}");
        assert!(log.contains("node-log close: sealed"), "{log}");
        let started = Instant::now();
        start("fourth").await;
        eprintln!("ready after {:?}", started.elapsed());
        assert!(started.elapsed() < Duration::from_secs(6));
        for cell in 0..CELLS {
            third.assert_rows(cell, "a").await;
        }
    });
}

/// A log that nobody can recover for now holds the readiness of a new pod only
/// until the deadline of the gate, and the log of the pod names the session.
#[test]
fn a_new_pod_does_not_wait_for_ever_for_a_dead_log() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let first = Node::start_with(root.path(), "first", &POD).await;
        // The first node has no rows of the dead one, and the other follower
        // can still come back, for longer than the gate.
        let bucket = celld::dev::open_local_bucket(&store.0).unwrap();
        let record = serde_json::json!({
            "node": "dead", "addr": "127.0.0.1:1", "expires_ms": 1,
            "ownership_index_generation": "g1",
            "log": { "state": "open", "epoch": 1, "ensemble": ["first", "gone"],
                     "tiered": 0, "active": true },
        });
        let record = serde_json::to_vec(&record).unwrap();
        bucket.put("nodes/dead.json", record).await.unwrap();

        let env = [&POD[..], &[("CELLD_READY_FLEET_GATE_MS", "4000")]].concat();
        let started = Instant::now();
        let second = Node::start_with(root.path(), "second", &env).await;
        let took = started.elapsed();
        assert!(took > Duration::from_secs(4), "{took:?}");
        assert!(took < Duration::from_secs(15), "{took:?}");
        second.wait_for("ready_with_an_open_log").await;
        let log = second.log.lock().unwrap().clone();
        let line = (log.lines()).find(|line| line.contains("ready_with_an_open_log"));
        assert!(line.unwrap().contains("dead/g1"), "{log}");
        first.kill().await;
    });
}

/// A container that is killed starts again within seconds at the same address,
/// and answers there while it waits to recover its own log. The other pod stops
/// meanwhile and has the last copy of that log.
#[test]
fn a_pod_that_stops_waits_for_a_leader_that_answers_during_its_boot() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = deploy(root).await;
        let address = free_address();
        let fixed = [&POD[..], &[("CELLD_INTERNAL_ADDR", address.as_str())]].concat();
        let (first, second) = tokio::join!(
            Node::start_with(root, "first", &fixed),
            Node::start_with(root, "second", &POD)
        );
        first.wait_for("fleet acks enabled").await;
        let promised = promise_through_the_log(&store, &first).await;

        first.kill().await;
        store.accept_rows();
        let (first, (log, _)) = tokio::join!(
            async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Node::start_with(root, "first", &fixed).await
            },
            stop_pod(root, "second", second)
        );
        for cell in promised {
            first.assert_rows(cell, "a").await;
        }
        assert_eq!(store.count(ANY_LOSS), 0, "{log}");
    });
}

/// A call to a cell of another node can run there and lose the proof that its
/// write is kept. The caller has to hear that, not a bare 500: only then it
/// knows that calling again can write twice.
#[test]
fn a_caller_hears_that_the_fate_of_its_write_is_not_known() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [("CELLD_DURABILITY", "bucket")];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        assert_eq!(owner.get("/0?rpc=a").await.unwrap(), (200, "a".into()));
        assert_eq!(caller.get("/0?rpc=b").await.unwrap(), (200, "a,b".into()));

        // The write is in the database of the owner, and the bucket refuses it.
        store.refuse_cells();
        let (reply, _) = tokio::join!(caller.get("/0?rpc=c"), async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            owner.stop().await
        });
        let (status, said) = reply.unwrap();
        assert_eq!(status, 500, "{said}");
        assert!(said.contains("durability unproven"), "{said}");
        assert!(said.contains("is not known"), "{said}");
    });
}

/// A bucket that was away kept a full node from evicting its four cells, and four
/// more wait for a place. One of the first has answered a message, and the reply
/// waits for the bucket. The drain takes this cell first and cuts the reply. That
/// ends its last work and lets the node make room, so another cell leaves while
/// the drain still has it on its list. A cell that the drain counts twice stays in
/// the count for good, and the stop sits out its no-progress interval.
#[test]
fn a_full_node_that_stops_counts_each_of_its_cells_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_MAX_RESIDENT_CELLS", "4"),
            ("CELLD_OPERATION_DEADLINE_MS", "60000"),
            // The bound of a pod: 25 seconds without progress.
            ("CELLD_SHUTDOWN_TOTAL_MS", "40000"),
        ];
        let node = Node::start_with(root.path(), "node", &env).await;
        for cell in 1..4 {
            let reply = node.get(&format!("/{cell}?put=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }
        // The drain begins with the cell that had the most requests.
        for _ in 0..3 {
            assert_eq!(node.get("/0").await.unwrap(), (200, String::new()));
        }
        let url = format!("ws://{}/0?socket", node.address);
        let mut client = ws_client::connect(&url, Default::default()).await;
        let client = client.as_mut().unwrap_or_else(|error| panic!("{error}"));

        // Each cell gets a row that no output waits for, so it is idle, and its
        // eviction fails.
        store.refuse_cells();
        for cell in 1..4 {
            let reply = node.get(&format!("/{cell}?after=b")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }
        assert_eq!(node.get("/0?after=x").await.unwrap(), (200, String::new()));
        for waiting in 4..8 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let sent = node.get(&format!("/{waiting}?unasked")).await.unwrap();
            assert_eq!(sent, (200, "sent".into()));
        }
        let failed = "celld durability proof failed for";
        while node.log.lock().unwrap().matches(failed).count() < 4 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let message = Frame::text(b"y".to_vec().into());
        client.socket.write_frame(message).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let began = Instant::now();
        let stop = tokio::spawn(node.stop());
        tokio::time::sleep(Duration::from_millis(500)).await;
        store.accept_cells();
        let log = stop.await.unwrap();
        let took = began.elapsed();
        eprintln!("the stop took {took:?}");
        assert!(!log.contains("shutdown_handoff_stalled"), "{took:?}: {log}");
        assert_eq!(store.owned_by("node"), 0, "{log}");

        let next = Node::start_with(root.path(), "next", &env[..1]).await;
        for cell in 1..4 {
            next.assert_rows(cell, "a,b").await;
        }
        next.assert_rows(0, "x,y").await;
    });
}

/// Clients open connections and send nothing, until the node has no descriptor
/// for one more. That must not end it, and it must keep some for itself: without
/// a connection to the store it would lose its lease.
#[test]
fn a_node_whose_descriptors_are_all_taken_goes_on() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = deploy(root).await;
        let (child, log) = Node::spawn_with_open_files(root, "node", 256);
        let mut node = Node::ready(child, log).await;
        let mut idle = Vec::new();
        // More than the node has descriptors. The kernel connects those that the node cannot
        // accept, on Linux thousands of them, so a refusal is no sign of a full node.
        let connect = || TcpStream::connect(&node.address);
        while idle.len() < 300 {
            match tokio::time::timeout(Duration::from_secs(1), connect()).await {
                Ok(Ok(client)) => idle.push(client),
                _ => break,
            }
        }
        node.wait_for("accept_failed").await;

        // Longer than a lease. The client has its connection from before.
        let new = node.get("/new?put=a").await.unwrap();
        assert_eq!(new, (200, "a".into()), "{}", node.log.lock().unwrap());
        let mut rows = Vec::new();
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(15) {
            rows.push("a");
            let kept = node.get("/kept?put=a").await.unwrap();
            assert_eq!(kept, (200, rows.join(",")));
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(node.child.try_wait().unwrap().is_none());
        let failures = node.log.lock().unwrap().matches("accept_failed").count();
        assert!(failures < 5, "{failures} lines");

        drop(idle);
        node.client = reqwest::Client::builder().no_proxy().build().unwrap();
        let health = node.get("/.well-known/celld/health");
        let health = tokio::time::timeout(Duration::from_secs(5), health).await;
        assert_eq!(health.unwrap().unwrap().0, 200);

        let log = node.stop().await;
        assert!(!log.contains("shutdown_handoff_stalled"), "{log}");
        assert_eq!(store.owned_by("node"), 0, "{log}");
        let next = Node::start(root, "next").await;
        let kept = next.get("/kept").await.unwrap();
        assert_eq!(kept, (200, rows.join(",")));
    });
}

/// Both nodes stop under load, and a new one takes over. The bucket is slow at
/// that moment, so writes that have run wait for their proof when their cells
/// are handed off. A client that gets an error writes again, so there must be
/// no error for a write that is kept, and no success for one that is not.
#[test]
fn a_stop_answers_the_writes_that_it_keeps() {
    run(stop_under_writes("bucket", 200));
}

/// The same when the proof of a write comes from the other node, which stops as
/// well. A write that waits then has lost its follower, and the bucket has to
/// prove it.
#[test]
fn a_stop_of_a_pair_answers_the_writes_that_it_keeps() {
    run(stop_under_writes("fleet", 50));
}

/// Write every `every_ms` while the pair stops, and for three seconds to the new node, and
/// compare the answers with the rows.
async fn stop_under_writes(durability: &str, every_ms: u64) {
    let root = tempfile::tempdir().unwrap();
    let store = deploy(root.path()).await;
    let env = [
        ("CELLD_DURABILITY", durability),
        ("CELLD_SHUTDOWN_TOTAL_MS", "40000"),
    ];
    let start = |name| Node::start_with(root.path(), name, &env);
    let (owner, caller) = tokio::join!(start("owner"), start("caller"));
    if durability == "fleet" {
        owner.wait_for("fleet acks enabled").await;
    }
    for cell in 0..4 {
        assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
    }

    // The writes come through the other node, as behind a load balancer. The
    // node that a client talks to waits for its requests before it hands off,
    // and the owner of the cell does not know how many are on their way.
    let address = Arc::new(Mutex::new(caller.address.clone()));
    let client = caller.client.clone();
    let enough = Arc::new(AtomicBool::new(false));
    let writes = tokio::spawn({
        let (address, enough) = (address.clone(), enough.clone());
        async move {
            let mut writes = Vec::new();
            for value in 0.. {
                if enough.load(Ordering::SeqCst) {
                    break;
                }
                let node = address.lock().unwrap().clone();
                let url = format!("http://{node}/{}?put={value}", value % 4);
                let sent = client.get(url).send();
                writes.push(tokio::spawn(async move {
                    match sent.await {
                        Ok(reply) => {
                            let status = reply.status().as_u16();
                            (status, reply.text().await.unwrap_or_else(|e| e.to_string()))
                        }
                        Err(error) => (0, format!("{error:?}")),
                    }
                }));
                tokio::time::sleep(Duration::from_millis(every_ms)).await;
            }
            futures_util::future::join_all(writes).await
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    store.refuse_rows();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stops = async { tokio::join!(owner.stop(), caller.stop()) };
    let new = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        store.accept_rows();
        let new = start("new").await;
        *address.lock().unwrap() = new.address.clone();
        new
    };
    let (_, new) = tokio::join!(stops, new);
    // A new node can need seconds for its start on a busy machine.
    tokio::time::sleep(Duration::from_secs(3)).await;
    enough.store(true, Ordering::SeqCst);

    // The writes go on to the new node, so the rows are read after the last.
    let writes = writes.await.unwrap();
    let mut kept = Vec::new();
    for cell in 0..4 {
        let started = Instant::now();
        let rows = loop {
            match new.get(&format!("/{cell}")).await {
                Ok((200, rows)) => break rows,
                reply => assert!(started.elapsed() < RECOVERY_LIMIT, "{reply:?}"),
            }
        };
        kept.extend(rows.split(',').map(str::to_owned));
    }
    let mut answered = 0;
    let mut wrong = Vec::new();
    for (value, reply) in writes.into_iter().enumerate() {
        let (status, body) = reply.unwrap();
        let rows = kept.iter().filter(|row| **row == value.to_string());
        let expected = usize::from(status == 200);
        let rows = rows.count();
        if rows != expected {
            wrong.push(format!("write {value}: {rows} rows, {status} {body}"));
        }
        if status == 200 {
            assert!(body.ends_with(&value.to_string()), "write {value}: {body}");
            answered += 1;
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(answered > 10, "only {answered} writes were answered");
}

/// The owner of a cell runs a write and is killed before it answers. The node
/// that sent it cannot know that, so it must not send the write again, and its
/// caller has to hear so.
#[test]
fn a_write_of_a_killed_node_does_not_run_twice() {
    run(async {
        for kind in ["put", "rpc"] {
            let root = tempfile::tempdir().unwrap();
            let store = deploy(root.path()).await;
            // The leases end only when the test says so.
            let env = [("CELLD_DURABILITY", "bucket"), ("CELLD_TTL_MS", "300000")];
            let start = |name| Node::start_with(root.path(), name, &env);
            let (owner, caller) = tokio::join!(start("owner"), start("caller"));
            assert_eq!(owner.get("/0").await.unwrap().0, 200);
            // This leaves an open tunnel between the nodes.
            let reply = caller.get(&format!("/0?{kind}=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));

            let write = tokio::spawn({
                let url = format!("http://{}/0?{kind}=b&stay", caller.address);
                let sent = caller.client.get(url).send();
                async move {
                    match sent.await {
                        Ok(reply) => (reply.status().as_u16(), reply.text().await.unwrap()),
                        // The write runs again somewhere, and stays there.
                        Err(error) => (0, error.to_string()),
                    }
                }
            });
            // The owner shows the row when the bucket has it.
            owner.assert_rows_within(0, "a,b").await;
            // The other node can take the cell as soon as the owner is gone.
            store.end_lease("owner", 0);
            tokio::time::sleep(Duration::from_secs(1)).await;
            owner.kill().await;

            let (status, said) = write.await.unwrap();
            caller.assert_rows(0, "a,b").await;
            assert_eq!(status, 500, "{kind}: {said}");
            assert!(said.contains("not known"), "{kind}: {said}");
        }
    });
}

/// The tunnels to a node that was killed are of no use, and the requests that
/// find them must not notice. The node has the same address as before.
#[test]
fn a_node_that_starts_again_is_reached_at_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let internal = free_address();
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_INTERNAL_ADDR", internal.as_str()),
        ];
        let caller = Node::start_with(root.path(), "caller", &env[..1]).await;
        let mut owner = Node::start_with(root.path(), "owner", &env).await;
        for cell in 0..8 {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        for turn in 0..2 {
            // Eight requests at once leave eight tunnels.
            for (kind, value) in [("put", "p"), ("rpc", "r")] {
                let paths = (0..8).map(|cell| format!("/{cell}?{kind}={value}{turn}"));
                let calls = paths.map(|path| {
                    let caller = &caller;
                    async move { caller.get(&path).await.unwrap() }
                });
                for reply in futures_util::future::join_all(calls).await {
                    assert_eq!(reply.0, 200, "turn {turn}, {kind}: {}", reply.1);
                }
            }
            owner.kill().await;
            owner = Node::start_with(root.path(), "owner", &env).await;
            for cell in 0..8 {
                assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
            }
        }
        let rows = (0..2).map(|turn| format!("p{turn},r{turn}"));
        caller
            .assert_rows(0, &rows.collect::<Vec<_>>().join(","))
            .await;
    });
}

/// The owner of a cell dies without a word, or leaves its cells behind. A request to
/// such a cell gets no connection, so it has not run. It waits for the next owner.
#[test]
fn a_request_without_a_connection_waits_for_the_next_owner() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [("CELLD_DURABILITY", "bucket"), ("CELLD_TTL_MS", "300000")];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        for cell in 0..3 {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
            // This leaves an open tunnel between the nodes.
            let reply = caller.get(&format!("/{cell}?put=a")).await.unwrap();
            assert_eq!(reply, (200, "a".into()));
        }
        owner.kill().await;
        let ends = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            store.end_lease("owner", 0);
        };
        let posted = async {
            let url = format!("http://{}/2?put=b", caller.address);
            let body = "x".repeat(100_000);
            let reply = caller.client.post(url).body(body).send().await.unwrap();
            (reply.status().as_u16(), reply.text().await.unwrap())
        };
        let (_, fetched, called, posted) =
            tokio::join!(ends, caller.get("/0?put=b"), caller.get("/1?rpc=b"), posted,);
        for reply in [fetched.unwrap(), called.unwrap(), posted] {
            assert_eq!(reply, (200, "a,b".into()));
        }
    });
}

/// The owner stops while the other node waits for a handler there. The handler ends in
/// time, so its caller gets the answer.
#[test]
fn a_stop_lets_the_handlers_end_that_another_node_waits_for() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        assert_eq!(owner.get("/0").await.unwrap().0, 200);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            owner.stop().await
        };
        let slow = caller.get("/0?put=a&ms=4000");
        // The cell still serves meanwhile.
        let next = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let started = Instant::now();
            (caller.get("/0?put=b").await.unwrap(), started.elapsed())
        };
        let (_, slow, (next, took)) = tokio::join!(stop, slow, next);
        assert_eq!(slow.unwrap(), (200, "a,b".into()));
        assert_eq!(next, (200, "a,b".into()));
        assert!(took < Duration::from_millis(1500), "{took:?}");
        caller.assert_rows(0, "a,b").await;
    });
}

/// A request comes to a busy cell after the stop has begun. It writes, and calls `fetch()`
/// when the earlier requests have ended. There is time for that, so it gets its answer.
#[test]
fn a_stop_lets_the_last_handler_call_fetch_after_its_write() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        assert_eq!(owner.get("/0").await.unwrap().0, 200);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            owner.stop().await
        };
        let first = caller.get("/0?put=a&ms=3000");
        let last = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let started = Instant::now();
            let path = format!("/0?put=b&ms=3000&effect={}", caller.address);
            (caller.get(&path).await.unwrap(), started.elapsed())
        };
        let (log, first, (last, took)) = tokio::join!(stop, first, last);
        assert_eq!(first.unwrap().0, 200);
        assert_eq!(last, (200, "a,b".into()), "{log}");
        assert!(took < Duration::from_secs(6), "{took:?}");
        caller.assert_rows(0, "a,b").await;
    });
}

/// A client of the node that stops has a request without an end. The cells that it does
/// not use go to the other node at once, and its own one goes when the time is over.
#[test]
fn a_request_without_an_end_does_not_hold_back_the_other_cells() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        // Nobody else can take a cell that the node leaves behind.
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
            ("CELLD_TTL_MS", "300000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        for cell in 0..8 {
            assert_eq!(owner.get(&format!("/{cell}?put=a")).await.unwrap().0, 200);
        }
        let endless = tokio::spawn({
            let url = format!("http://{}/endless?put=a&stay", owner.address);
            let sent = owner.client.get(url).send();
            async move {
                let reply = sent.await.unwrap();
                (reply.status().as_u16(), reply.text().await.unwrap())
            }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        let started = Instant::now();
        let stop = async {
            let log = owner.stop().await;
            (log, started.elapsed())
        };
        let others = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            for cell in 0..8 {
                let reply = caller.get(&format!("/{cell}")).await.unwrap();
                assert_eq!(reply, (200, "a".into()));
            }
            started.elapsed()
        };
        let ((log, stopped), took) = tokio::join!(stop, others);
        assert!(took < Duration::from_secs(12), "{took:?}: {log}");
        assert!(stopped > Duration::from_secs(14), "{stopped:?}: {log}");
        assert!(stopped < Duration::from_secs(24), "{stopped:?}: {log}");
        let (status, said) = endless.await.unwrap();
        assert_eq!(status, 500, "{said}");
        assert!(said.contains("did not finish"), "{said}");
        caller.assert_rows_within(0, "a").await;
        let row = caller.get("/endless").await.unwrap();
        assert_eq!(row, (200, "a".into()));
    });
}

/// The owner stops and has given its cells away, but for the one of a request without an
/// end. The other node has the old routes, and sends uploads that it does not hold in
/// memory, those from 1 MiB and those without a length. They did not run at the old
/// owner, so they go to the next one, whole.
#[test]
fn an_upload_with_an_old_route_reaches_the_next_owner() {
    run(async {
        const CELLS: usize = 8;
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
            ("CELLD_TTL_MS", "300000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        // The cells go to one of the others, and the other one has the old route.
        let (owner, second, third) = tokio::join!(start("owner"), start("second"), start("third"));
        let callers = [&second, &third];
        let upload = |caller: &Node, cell: usize, more: &str, expect: Option<&str>| {
            let url = format!("http://{}/{cell}?{more}", caller.address);
            let mut call = caller.client.post(url);
            if let Some(expect) = expect {
                call = call.header("expect", expect);
            }
            let call = if cell.is_multiple_of(2) {
                call.body(vec![7; 2 << 20])
            } else {
                let chunks = (0..32).map(|_| Ok::<_, std::io::Error>(vec![7; 64 << 10]));
                let chunks = futures_util::stream::iter(chunks);
                call.body(reqwest::Body::wrap_stream(chunks))
            };
            async move {
                let reply = call.send().await.unwrap();
                (reply.status().as_u16(), reply.text().await.unwrap())
            }
        };
        for cell in 0..CELLS {
            assert_eq!(owner.get(&format!("/{cell}?put=a")).await.unwrap().0, 200);
            for caller in callers {
                // The object sees no header of the nodes. An application can have its own.
                let none = upload(caller, cell, "size", None).await;
                assert_eq!(none, (200, "2097152,".into()));
                let own = upload(caller, cell, "size", Some("100-continue")).await;
                assert_eq!(own, (200, "2097152,100-continue".into()));
            }
        }
        // An object that answers without a look at the body does not wait for it. The
        // client can lose that answer, because the node closes on what it still sends.
        let unread = second
            .client
            .post(format!("http://{}/0?unread", second.address));
        let unread = unread.body(vec![7; 2 << 20]).send();
        let _ = tokio::time::timeout(Duration::from_secs(10), unread)
            .await
            .unwrap();
        let endless = tokio::spawn({
            let url = format!("http://{}/endless?stay", owner.address);
            owner.client.get(url).send()
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        let uploads = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let mut replies = Vec::new();
            for cell in 0..CELLS {
                for caller in callers {
                    replies.push(upload(caller, cell, "size", None).await);
                }
            }
            replies
        };
        let (log, replies) = tokio::join!(owner.stop(), uploads);
        for reply in replies {
            assert_eq!(reply, (200, "2097152,".into()), "{log}");
        }
        for cell in 0..CELLS {
            second.assert_rows(cell, "a").await;
        }
        drop(endless);
    });
}

/// The same for a call of another node. It has run, so nobody sends it again.
#[test]
fn a_call_that_a_stop_cuts_is_not_sent_again() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_DURABILITY", "bucket")];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        let calls = ["/0?put=a&stay", "/1?rpc=a&stay"].map(|path| {
            let url = format!("http://{}{path}", caller.address);
            let client = caller.client.clone();
            (path, client, url)
        });
        for cell in 0..2 {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        let calls = calls.map(|(path, client, url)| {
            tokio::spawn(async move {
                let reply = client.get(url).send().await.unwrap();
                (path, reply.status().as_u16(), reply.text().await.unwrap())
            })
        });
        owner.assert_rows_within(0, "a").await;
        owner.assert_rows_within(1, "a").await;
        let log = owner.stop().await;
        for call in calls {
            let (path, status, said) = call.await.unwrap();
            assert_eq!(status, 500, "{path}: {said}");
            assert!(said.contains("did not finish"), "{path}: {said}\n{log}");
        }
        for cell in 0..2 {
            caller.assert_rows_within(cell, "a").await;
        }
    });
}

/// Write `value` to a cell, with a body of 128 KiB. The status and the answer.
fn post(node: &Node, cell: usize, value: usize, more: &str) -> JoinHandle<(u16, String)> {
    let url = format!("http://{}/{cell}?put=v{value}{more}", node.address);
    let sent = node.client.post(url).body(vec![7; 128 << 10]).send();
    tokio::spawn(async move {
        let reply = sent.await.unwrap();
        (reply.status().as_u16(), reply.text().await.unwrap())
    })
}

/// How often a cell has kept each value.
fn times(rows: &str) -> BTreeMap<String, usize> {
    let mut times = BTreeMap::new();
    for row in rows.split(',').filter(|row| !row.is_empty()) {
        *times.entry(row.to_owned()).or_default() += 1;
    }
    times
}

/// The node took these requests before the stop, and their bodies wait for room. Each
/// one gets its turn, here or at the next owner of its cell, and runs once.
#[test]
fn a_stop_answers_the_requests_whose_bodies_wait() {
    run(async {
        const REQUESTS: usize = 40;
        const ROOMS: usize = 20;
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        // Room for eight bodies, so these take five turns.
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "40000"),
            ("CELLD_REQUEST_BODY_BUDGET_MB", "1"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, next) = tokio::join!(start("owner"), start("next"));
        for cell in 0..ROOMS {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        let sent: Vec<_> = (0..REQUESTS)
            .map(|value| post(&owner, value % ROOMS, value, "&ms=1500"))
            .collect();
        tokio::time::sleep(Duration::from_millis(700)).await;
        let late = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let gone = ROOMS - store.owned_by("owner");
            let url = format!("http://{}/0?put=late", owner.address);
            let late = reqwest::Client::builder().no_proxy().build().unwrap();
            let late = late.post(url).body(vec![7; 128 << 10]).send().await;
            (gone, late.map(|reply| reply.status().as_u16()))
        };
        let pid = owner.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        let (gone, late) = late.await;

        let mut wrong = Vec::new();
        for (value, reply) in sent.into_iter().enumerate() {
            let (status, said) = reply.await.unwrap();
            if status != 200 || !times(&said).contains_key(&format!("v{value}")) {
                wrong.push(format!("{value}: {status} {said}"));
            }
        }
        let log = owner.stop().await;
        assert!(wrong.is_empty(), "{} wrong: {wrong:#?}\n{log}", wrong.len());
        assert!(gone > 0, "no cell went while requests waited");
        assert_eq!(late.unwrap(), 503);
        for cell in 0..ROOMS {
            let expected = [cell, cell + ROOMS].map(|value| (format!("v{value}"), 1));
            assert_eq!(
                times(&next.rows(cell).await),
                expected.into(),
                "cell {cell}"
            );
        }
    });
}

/// The time of the stop ends before all have had their turn. The others hear that they
/// did not run. A connection that just breaks would not tell.
#[test]
fn a_stop_refuses_the_bodies_that_wait_until_its_end() {
    run(async {
        const REQUESTS: usize = 48;
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        // Six turns of four seconds, and fifteen seconds for the handlers.
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
            ("CELLD_REQUEST_BODY_BUDGET_MB", "1"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, next) = tokio::join!(start("owner"), start("next"));
        for cell in 0..REQUESTS {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        let sent: Vec<_> = (0..REQUESTS)
            .map(|value| post(&owner, value, value, "&ms=4000"))
            .collect();
        tokio::time::sleep(Duration::from_millis(700)).await;
        let log = owner.stop().await;
        let mut refused = 0;
        for (value, reply) in sent.into_iter().enumerate() {
            let (status, said) = reply.await.unwrap();
            let expected = match status {
                200 => format!("v{value}"),
                503 => String::new(),
                _ => panic!("{value}: {status} {said}\n{log}"),
            };
            assert_eq!(next.rows(value).await, expected, "{value}: {status}");
            refused += usize::from(status == 503);
        }
        assert!((8..=24).contains(&refused), "{refused} refused\n{log}");
    });
}

/// Writes that a node accepted before its stop, and that ask for their new cells only
/// after it: other bodies keep the queue busy until then.
async fn writes_after_the_stop(node: &Node, cells: usize) -> Vec<JoinHandle<(u16, String)>> {
    for value in 100..108 {
        drop(post(node, value, value, "&ms=1500"));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let sent = (0..cells)
        .map(|value| post(node, value, value, ""))
        .collect();
    tokio::time::sleep(Duration::from_millis(400)).await;
    sent
}

const BODIES: [(&str, &str); 3] = [
    ("CELLD_DURABILITY", "bucket"),
    ("CELLD_SHUTDOWN_TOTAL_MS", "16000"),
    ("CELLD_REQUEST_BODY_BUDGET_MB", "1"),
];

/// New ids are ordinary while pods are replaced. Nobody owns such a cell, and a node
/// that stops takes none, so another one gets the request.
#[test]
fn a_stop_sends_a_request_for_a_new_cell_to_another_node() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, &BODIES);
        let (owner, next) = tokio::join!(start("owner"), start("next"));
        let sent = writes_after_the_stop(&owner, 24).await;
        let log = owner.stop().await;
        for (value, reply) in sent.into_iter().enumerate() {
            let reply = reply.await.unwrap();
            assert_eq!(reply, (200, format!("v{value}")), "{log}");
            next.assert_rows(value, &format!("v{value}")).await;
        }
    });
}

/// The only node stops, and the pod that replaces it comes a moment later.
#[test]
fn a_request_for_a_new_cell_waits_for_the_next_pod() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let owner = Node::start_with(root.path(), "owner", &BODIES).await;
        let sent = writes_after_the_stop(&owner, 24).await;
        let next = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Node::start_with(root.path(), "next", &BODIES).await
        };
        let (log, next) = tokio::join!(owner.stop(), next);
        for (value, reply) in sent.into_iter().enumerate() {
            let reply = reply.await.unwrap();
            assert_eq!(reply, (200, format!("v{value}")), "{log}");
            next.assert_rows(value, &format!("v{value}")).await;
        }
    });
}

/// The same for cells that the node owned. It has released them and found nobody to
/// take them when the requests come to wait, and they have not run.
#[test]
fn a_request_for_a_released_cell_waits_for_the_next_pod() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let owner = Node::start_with(root.path(), "owner", &BODIES).await;
        for cell in 0..24 {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        let sent = writes_after_the_stop(&owner, 24).await;
        let next = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Node::start_with(root.path(), "next", &BODIES).await
        };
        let (log, next) = tokio::join!(owner.stop(), next);
        for (value, reply) in sent.into_iter().enumerate() {
            let reply = reply.await.unwrap();
            assert_eq!(reply, (200, format!("v{value}")), "{log}");
            next.assert_rows(value, &format!("v{value}")).await;
        }
    });
}

/// The next pod has published its lease and takes no call for a few seconds, because the
/// bucket is slow to answer it. It says that it starts, and has the calls when it is there.
#[test]
fn a_request_waits_for_a_pod_that_is_slow_to_start() {
    run(async {
        static LEASES: AtomicUsize = AtomicUsize::new(0);
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let slow = SlowS3::serve_late(
            &store,
            |_, _, _| false,
            |method, target| {
                let lease = method == "PUT" && target.contains("nodes/next.json");
                let first = lease && LEASES.fetch_add(1, Ordering::SeqCst) == 0;
                Duration::from_secs(if first { 4 } else { 0 })
            },
        );
        let owner = Node::start_with(root.path(), "owner", &BODIES).await;
        for cell in 0..24 {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        let sent = writes_after_the_stop(&owner, 24).await;
        let next = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let env = [&BODIES[..], &slow.env()].concat();
            Node::start_with(root.path(), "next", &env).await
        };
        let (log, next) = tokio::join!(owner.stop(), next);
        assert!(log.contains("the peer still starts"), "{log}");
        for (value, reply) in sent.into_iter().enumerate() {
            let reply = reply.await.unwrap();
            assert_eq!(reply, (200, format!("v{value}")), "{log}");
            next.assert_rows(value, &format!("v{value}")).await;
        }
    });
}

/// The only node stops, and no other one comes. The clients hear that nothing ran, in
/// the time of the stop.
#[test]
fn a_request_for_a_new_cell_without_another_node_says_that_it_did_not_run() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start_with(root.path(), "node", &BODIES).await;
        let sent = writes_after_the_stop(&node, 4).await;
        let log = node.stop().await;
        for reply in sent {
            let (status, said) = reply.await.unwrap();
            assert_eq!(status, 500, "{said}\n{log}");
            assert!(said.contains("the call did not run"), "{said}\n{log}");
        }
        let next = Node::start_with(root.path(), "next", &BODIES).await;
        for cell in 0..4 {
            next.assert_rows(cell, "").await;
        }
    });
}

/// An object refuses a call without a look at its body, as for a wrong key. The owner
/// closes the tunnel after such an answer, and the next call must not go out on it.
#[test]
fn a_call_after_a_refused_body_gets_its_answer() {
    run(async {
        const CELLS: usize = 24;
        const CALLS: usize = 40;
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_DURABILITY", "bucket")];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        for cell in 0..CELLS {
            assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
        }
        for kib in [128, 900] {
            let calls = (0..CELLS).map(|cell| {
                let url = format!("http://{}/{cell}?unread&put={kib}", caller.address);
                let client = caller.client.clone();
                async move {
                    let mut wrong = Vec::new();
                    for _ in 0..CALLS {
                        let sent = client.post(&url).body(vec![7; kib << 10]).send();
                        let reply = sent.await.unwrap();
                        if reply.status() != 200 {
                            wrong.push(reply.text().await.unwrap());
                        }
                    }
                    wrong
                }
            });
            let wrong = futures_util::future::join_all(calls).await.concat();
            let all = CELLS * CALLS;
            assert!(
                wrong.is_empty(),
                "{} of {all} calls with {kib} KiB: {}",
                wrong.len(),
                wrong[0]
            );
        }
        for cell in 0..CELLS {
            let rows = owner.rows(cell).await;
            assert_eq!(rows.split(',').count(), 2 * CALLS, "cell {cell}");
        }
        // The close is between the nodes, and the Worker does not see it.
        let url = format!("http://{}/0?headers&unread", caller.address);
        let reply = caller.client.post(url).body(vec![7; 128 << 10]).send();
        let headers = reply.await.unwrap().text().await.unwrap();
        assert!(!headers.contains("connection"), "{headers}");
    });
}

/// Both nodes were killed and start again at their old addresses, one later than the
/// other. The first one still sends to the second, whose lease lives, and which only
/// recovers its log. That one says that it starts, so nothing has run, and every kind of
/// call waits for it.
#[test]
fn calls_wait_for_a_node_that_starts_at_its_old_address() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let addresses = [free_address(), free_address()];
        let env = |node: usize| {
            let own = [
                ("CELLD_INTERNAL_ADDR", addresses[node].as_str()),
                ("CELLD_TTL_MS", "60000"),
            ];
            [&own[..], &KEEP_FOLLOWER].concat()
        };
        let (early, late) = (env(0), env(1));
        let (first, second) = tokio::join!(
            Node::start_with(root.path(), "early", &early),
            Node::start_with(root.path(), "late", &late)
        );
        second.wait_for("fleet acks enabled").await;
        for cell in 0..4 {
            assert_eq!(second.get(&format!("/{cell}?put=a")).await.unwrap().0, 200);
        }
        tokio::join!(first.kill(), second.kill());
        store.end_lease("early", 0);
        let first = Node::start_with(root.path(), "early", &early).await;
        let (child, log) = Node::spawn(root.path(), "late", &late);
        logged_within(&log, "predecessor recovery attempt 1 failed", 30).await;

        let streamed = async {
            let url = format!("http://{}/2?put=b", first.address);
            let sent = first.client.post(url).body(vec![7; 2 << 20]).send();
            let reply = sent.await.unwrap();
            (reply.status().as_u16(), reply.text().await.unwrap())
        };
        let socket = async {
            let url = format!("ws://{}/3?socket", first.address);
            let connected = ws_client::connect(&url, Default::default()).await;
            let mut client = connected.unwrap_or_else(|error| panic!("{error}"));
            let row = Frame::text(b"b".to_vec().into());
            client.socket.write_frame(row).await.unwrap();
            assert_eq!(&*client.socket.read_frame().await.unwrap().payload, b"kept");
        };
        let ends = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            store.end_lease("late", 0);
        };
        let (fetched, called, streamed, (), (), second) = tokio::join!(
            first.get("/0?put=b"),
            first.get("/1?rpc=b"),
            streamed,
            socket,
            ends,
            Node::ready(child, log)
        );
        for reply in [fetched.unwrap(), called.unwrap(), streamed] {
            assert_eq!(reply, (200, "a,b".into()));
        }
        for cell in 0..4 {
            second.assert_rows(cell, "a,b").await;
        }
    });
}

/// A handler on the other node outlasts the stop of the node that its client talks to.
/// The client hears so before its connection goes, and the handler runs once. A client
/// that does not read its answer holds nothing up.
#[test]
fn a_stop_answers_a_request_that_does_not_end_elsewhere() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "16000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        assert_eq!(owner.get("/0").await.unwrap().0, 200);
        let endless = tokio::spawn({
            let url = format!("http://{}/0?put=a&stay", caller.address);
            let sent = caller.client.get(url).send();
            async move {
                let reply = sent.await.unwrap();
                (reply.status().as_u16(), reply.text().await.unwrap())
            }
        });
        owner.assert_rows_within(0, "a").await;
        let started = Instant::now();
        let log = caller.stop().await;
        let took = started.elapsed();
        let (status, said) = endless.await.unwrap();
        assert_eq!(status, 500, "{said}");
        assert!(said.contains("the node stops"), "{said}");
        assert!(took < Duration::from_secs(16), "{took:?}: {log}");
        owner.assert_rows(0, "a").await;

        let mut deaf = TcpStream::connect(&owner.address).await.unwrap();
        let request = format!("GET /0?large HTTP/1.1\r\nhost: {}\r\n\r\n", owner.address);
        deaf.write_all(request.as_bytes()).await.unwrap();
        deaf.peek(&mut [0]).await.unwrap();
        let started = Instant::now();
        let log = owner.stop().await;
        let took = started.elapsed();
        assert!(took < Duration::from_secs(8), "{took:?}: {log}");
    });
}

/// The first node of a fleet looks for the leases of the others before the bucket has
/// its own, and finds none. It gives the claim on the shared sample back, so the next
/// look is not refused for as long as the claim would last, 15 seconds.
#[test]
fn a_look_at_an_empty_fleet_gives_its_claim_back() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let slow = SlowS3::serve(&store, |method, target, _| {
            if method == "PUT" && target.contains("/nodes/") {
                std::thread::sleep(Duration::from_millis(500));
            }
            false
        });
        let node = Node::start_with(root.path(), "node", &slow.env()).await;
        node.wait_for("found no live node lease").await;
        node.wait_within("fleet_sample_refreshed", 9).await;
    });
}

/// The node that refreshed the shared sample died, and there is no older one. A request
/// that needs another node does not wait for the end of that claim: the leases of the
/// nodes say which ones live.
#[test]
fn a_stop_finds_the_other_node_without_the_shared_sample() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, &BODIES);
        let (owner, next) = tokio::join!(start("owner"), start("next"));
        let expires_ms = celld::ownership_store::now_ms() + 120_000;
        store.execute(&format!(
            "UPDATE objects SET body = CAST('{{\"refreshing\":{{\"expires_ms\":{expires_ms}}}}}'
             AS BLOB) WHERE key LIKE '%fleet/capacity-v1.json'"
        ));
        let sent = writes_after_the_stop(&owner, 24).await;
        let log = owner.stop().await;
        for (value, reply) in sent.into_iter().enumerate() {
            let reply = reply.await.unwrap();
            assert_eq!(reply, (200, format!("v{value}")), "{log}");
            next.assert_rows(value, &format!("v{value}")).await;
        }
        // Many requests asked at once, again and again, and shared a few looks.
        let looks = log.matches("fleet_leases_read").count();
        assert!((1..=4).contains(&looks), "{looks} looks: {log}");
    });
}

/// The shared sample answers, but it is from before the new pod came. A node that stops
/// alone has no time to wait for the next one.
#[test]
fn a_stop_finds_a_pod_that_is_younger_than_the_shared_sample() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [&BODIES[..], &[("CELLD_REBALANCE_INTERVAL_MS", "60000")]].concat();
        let owner = Node::start_with(root.path(), "owner", &env).await;
        owner.wait_for("fleet_sample_refreshed").await;
        let sent = writes_after_the_stop(&owner, 8).await;
        let next = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Node::start_with(root.path(), "next", &env).await
        };
        let (log, next) = tokio::join!(owner.stop(), next);
        for (value, reply) in sent.into_iter().enumerate() {
            let reply = reply.await.unwrap();
            assert_eq!(reply, (200, format!("v{value}")), "{log}");
            next.assert_rows(value, &format!("v{value}")).await;
        }
    });
}

/// A pod has handed its objects over and closes its log. Another one that still has the
/// old routes calls it until the exit. Nothing runs there any more, so no client may
/// hear that it is not known.
#[test]
fn calls_with_an_old_route_cross_the_exit_of_a_pod() {
    run(async {
        const CELLS: usize = 480;
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "40000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller, _next) = tokio::join!(start("owner"), start("caller"), start("next"));
        let each = |node: &Node| {
            let (client, address) = (node.client.clone(), node.address.clone());
            futures_util::stream::iter(0..CELLS)
                .map(move |cell| {
                    let sent = client.get(format!("http://{address}/{cell}")).send();
                    async move { assert_eq!(sent.await.unwrap().status(), 200) }
                })
                .buffer_unordered(16)
                .collect::<Vec<_>>()
        };
        each(&owner).await;
        each(&caller).await;
        let released = async {
            owner.wait_for("drain_token_released").await;
            let calls = futures_util::stream::iter(0..CELLS).map(|cell| {
                let url = format!("http://{}/{cell}?put=a", caller.address);
                let sent = caller.client.get(url).send();
                async move {
                    let reply = sent.await.unwrap();
                    let status = reply.status().as_u16();
                    (cell, status, reply.text().await.unwrap())
                }
            });
            calls.buffer_unordered(8).collect::<Vec<_>>().await
        };
        let pid = owner.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        let replies = released.await;
        let log = owner.stop().await;
        let wrong: Vec<_> = replies
            .iter()
            .filter(|(_, status, _)| *status != 200)
            .collect();
        assert!(
            wrong.is_empty(),
            "{} of {CELLS}: {:?}\n{log}",
            wrong.len(),
            wrong[0]
        );
        for (cell, _, rows) in replies {
            assert_eq!(rows, "a", "cell {cell}");
        }
    });
}

/// A proxy before the nodes can tell an answer that a stop has cut from the failure of
/// an application, and only celld can say so: not an application that caught the error
/// and answered itself, or that threw the same words.
#[test]
fn an_answer_that_a_stop_has_cut_says_so() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "16000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (owner, caller) = tokio::join!(start("owner"), start("caller"));
        let ways = [
            ("GET", "stay", Some("stopped")),
            ("HEAD", "stay", Some("stopped")),
            ("UPGRADE", "stay", Some("stopped")),
            ("GET", "caught=again", Some("stopped")),
            ("GET", "caught=again&named", Some("stopped")),
            ("GET", "caught=copy", Some("worker")),
            ("GET", "caught=answer", None),
            ("GET", "caught=answer&named", None),
        ];
        // The object is on the node that stops, and the Worker on this one or the other.
        let mut calls = Vec::new();
        for (side, node) in [("owner", &owner), ("caller", &caller)] {
            for (method, way, mark) in ways {
                let cell = calls.len();
                assert_eq!(owner.get(&format!("/{cell}")).await.unwrap().0, 200);
                calls.push((
                    side,
                    node,
                    method,
                    format!("/{cell}?put=a&stay&{way}"),
                    mark,
                ));
            }
        }
        let cells = calls.len();
        for method in ["GET", "HEAD", "UPGRADE"] {
            calls.push(("owner", &owner, method, "/0?hold".into(), Some("stopped")));
        }
        let calls: Vec<_> = calls
            .into_iter()
            .map(|(side, node, method, path, mark)| {
                let upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\n\
                               Sec-WebSocket-Version: 13\r\n\
                               Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
                let (verb, more) = match method {
                    "UPGRADE" => ("GET", upgrade),
                    verb => (verb, ""),
                };
                let request = format!("{verb} {path} HTTP/1.1\r\nHost: h\r\n{more}\r\n");
                let address = node.address.clone();
                let reply = tokio::spawn(async move {
                    let mut socket = TcpStream::connect(&address).await.unwrap();
                    socket.write_all(request.as_bytes()).await.unwrap();
                    let mut reply = Vec::new();
                    let mut some = [0; 4096];
                    // The head, and the body that comes with it.
                    while !reply.windows(4).any(|end| end == b"\r\n\r\n") {
                        match socket.read(&mut some).await {
                            Ok(0) | Err(_) => break,
                            Ok(read) => reply.extend(&some[..read]),
                        }
                    }
                    let rest = Duration::from_millis(500);
                    while let Ok(Ok(read @ 1..)) =
                        tokio::time::timeout(rest, socket.read(&mut some)).await
                    {
                        reply.extend(&some[..read]);
                    }
                    String::from_utf8_lossy(&reply).into_owned()
                });
                (format!("{side} {method} {path}"), mark, reply)
            })
            .collect();
        for cell in 0..cells {
            owner.assert_rows_within(cell, "a").await;
        }
        let log = owner.stop().await;
        let mut wrong = Vec::new();
        for (call, mark, reply) in calls {
            let reply = reply.await.unwrap();
            let seen = reply
                .lines()
                .find_map(|line| line.strip_prefix("x-celld-error: "));
            let mut right = reply.starts_with("HTTP/1.1 500") && seen == mark;
            if call.contains("GET") && !call.contains("hold") {
                right &= reply.contains("the call ran and did not finish");
            }
            if call.contains("caught=answer") {
                // As on Cloudflare, for the code that called the object.
                right &= reply.contains(",true,true]");
            }
            if !right {
                wrong.push(format!("{call}: wanted {mark:?}\n{reply}"));
            }
        }
        assert!(wrong.is_empty(), "{}\n{log}", wrong.join("\n\n"));
    });
}

/// Each object writes a row after its answer, and nobody asks it again. The node
/// is killed three seconds later, and the other one has the rows: from the
/// bucket, or from its own disk when the bucket took none.
async fn writes_after_the_answer(durability: &str) {
    let root = tempfile::tempdir().unwrap();
    let store = deploy(root.path()).await;
    let mut env = KEEP_FOLLOWER.to_vec();
    env.push(("CELLD_DURABILITY", durability));
    let first = Node::start_with(root.path(), "first", &env).await;
    let fleet = durability == "fleet";
    let mut second = None;
    if fleet {
        second = Some(Node::start_with(root.path(), "second", &env).await);
        first.wait_for("fleet acks enabled").await;
        store.refuse_rows();
    }
    let writes = [
        ("work", "/1?from=work&later=a", "/1"),
        ("timer", "/2?after=a", "/2"),
        ("facet", "/3?from=facet&later=a", "/3?child"),
        ("alarm", "/4?from=alarm&later=a", "/4"),
    ];
    for (name, write, _) in writes {
        let reply = first.get(write).await.unwrap();
        assert_eq!(reply, (200, String::new()), "{name}");
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    first.kill().await;
    if fleet {
        store.accept_rows();
    }
    store.end_lease("first", 0);
    let second = match second {
        Some(second) => second,
        None => Node::start_with(root.path(), "second", &env).await,
    };
    let mut lost = Vec::new();
    for (name, _, read) in writes {
        let started = Instant::now();
        let row = loop {
            match second.get(read).await {
                Ok((200, row)) => break row,
                reply => assert!(started.elapsed() < RECOVERY_LIMIT, "{name}: {reply:?}"),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        if row != "a" {
            lost.push((name, row));
        }
    }
    assert!(lost.is_empty(), "lost {lost:?}");
}

#[test]
fn a_write_after_the_answer_is_in_the_bucket_without_another_request() {
    run(writes_after_the_answer("bucket"));
}

#[test]
fn a_write_after_the_answer_is_on_the_follower_without_another_request() {
    run(writes_after_the_answer("fleet"));
}

/// While the bucket refuses a write that nobody waits for, the node tries again
/// with longer and longer pauses. A request does not wait for such a pause.
#[test]
fn a_write_after_the_answer_is_tried_again_without_a_loop() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [("CELLD_DURABILITY", "bucket")];
        let node = Node::start_with(root.path(), "node", &env).await;
        // The first request creates the table.
        assert_eq!(node.get("/1").await.unwrap(), (200, String::new()));
        store.refuse_rows();
        let reply = node.get("/1?from=work&later=a").await.unwrap();
        assert_eq!(reply, (200, String::new()));
        tokio::time::sleep(Duration::from_secs(12)).await;
        let log = node.log.lock().unwrap().clone();
        let tries = (log.matches("a write that nobody waits for is not durable yet")).count();
        // After 1, 2, 4 and 8 seconds. Without the pauses it is one each 50 ms.
        assert!((2..=5).contains(&tries), "{tries} tries: {log}");

        store.accept_rows();
        let started = Instant::now();
        let reply = node.get("/1?put=b").await.unwrap();
        assert_eq!(reply, (200, "a,b".into()));
        assert!(started.elapsed() < Duration::from_secs(3));
    });
}

/// A full node sends a call for a new cell to another one, which has room by the last
/// sample and has none any more. Nothing ran there, so the call waits for the first room
/// anywhere, an RPC as well as a fetch.
#[test]
fn a_call_that_meets_a_full_node_goes_on() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_DURABILITY", "bucket"),
            ("CELLD_MAX_RESIDENT_CELLS", "1"),
            ("CELLD_OPERATION_DEADLINE_MS", "5000"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        for (kind, name) in [("rpc", "by-rpc"), ("put", "by-fetch")] {
            // Each of them holds the only place of its node for a time.
            let busy = |node: &Node, ms: u64| {
                let url = format!("http://{}/{kind}-{ms}?ms={ms}", node.address);
                tokio::spawn(node.client.get(url).send())
            };
            let holds = [busy(&second, 9_000), busy(&first, 3_000)];
            tokio::time::sleep(Duration::from_millis(700)).await;
            let started = Instant::now();
            let reply = first.get(&format!("/{name}?{kind}=a")).await.unwrap();
            let took = started.elapsed();
            assert_eq!(reply, (200, "a".into()), "{kind} after {took:?}");
            assert!(took < Duration::from_secs(7), "{kind}: {took:?}");
            for hold in holds {
                assert_eq!(hold.await.unwrap().unwrap().status(), 200);
            }
        }
    });
}

/// The follower goes while its leader runs one long statement, and a node with an
/// empty disk takes its place. The bucket has every row by then. When the leader goes
/// too, nobody waits for the follower, and no loss is declared.
#[test]
fn a_follower_that_was_replaced_is_no_loss_when_the_bucket_has_its_rows() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = short_lease();
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        first.assert_rows(0, "").await;
        assert_eq!(first.get("/0?put=a").await.unwrap(), (200, "a".into()));
        let started = Instant::now();
        while store.count("%.ltx%") == 0 {
            assert!(started.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let busy = format!("http://{}/0?busy", first.address);
        tokio::spawn(first.client.get(busy).send());

        second.stop().await;
        let third = start("third").await;
        // The lease of the second one, and a tick of the maintenance.
        let named = "SELECT count(*) FROM objects WHERE key LIKE '%nodes/first.json'
                     AND json_extract(CAST(body AS TEXT), '$.log.ensemble[0]') = 'third'";
        let started = Instant::now();
        while store.with(|db| db.query_row(named, [], |row| row.get::<_, u32>(0))) == 0 {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the log stays with the node that is gone\n{}",
                first.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // A stop would end the statement and close the log.
        first.kill().await;
        third.assert_rows(0, "a").await;
        assert_eq!(store.count(ANY_LOSS), 0);
    });
}

/// Let a node stop until it has the drain token. A request that never ends keeps its
/// cell, and so the token, for as long as a handler gets.
async fn stop_with_the_token(node: &Node) {
    let hanging = format!("http://{}/hanging?hang", node.address);
    // The client would give up after 20 seconds, and with it the drain would end. The pod
    // that waits for it can take half of that to start on a busy machine.
    let hanging = node.client.get(hanging).timeout(Duration::from_secs(60));
    tokio::spawn(hanging.send());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let pid = node.child.id().unwrap().to_string();
    let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(kill.unwrap().success());
    node.wait_for("drain_token_acquired").await;
    assert!(!node.logged("drain_token_released"));
}

/// The lease of the dead donor ends after 10 seconds, its token after 120. Readiness
/// is what the fleet waits for, so an application of two nodes is away meanwhile.
#[test]
fn a_new_pod_does_not_wait_for_the_token_of_a_dead_donor() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, &POD);
        let (first, _second) = tokio::join!(start("first"), start("second"));
        stop_with_the_token(&first).await;
        first.kill().await;
        let started = Instant::now();
        let _third = start("third").await;
        let took = started.elapsed();
        assert!(took < Duration::from_secs(60), "{took:?}");
    });
}

/// The next node that stops has 40 seconds for all, and spent 30 of them on the token.
#[test]
fn a_stop_does_not_wait_for_the_token_of_a_dead_donor() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let ungated = [&POD[..], &[("CELLD_READY_FLEET_GATE_MS", "0")]].concat();
        let start = |name| Node::start_with(root.path(), name, &ungated);
        let (first, second, _third) = tokio::join!(start("first"), start("second"), start("third"));
        stop_with_the_token(&first).await;
        first.kill().await;
        store.end_lease("first", 0);
        let log = second.stop().await;
        assert!(log.contains("drain_token_acquired"), "{log}");
        assert!(!log.contains("drain_token_bypassed"), "{log}");
    });
}

/// A donor that lives holds a new pod back for as long as it drains, also for longer than
/// a lease, and the log of the new one says so.
#[test]
fn a_new_pod_waits_for_a_donor_that_lives() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let start = |name| Node::start_with(root.path(), name, &POD);
        let (mut first, _second) = tokio::join!(start("first"), start("second"));
        stop_with_the_token(&first).await;
        let third = start("third").await;
        assert!(first.logged("drain_token_released"));
        first.child.wait().await.unwrap();
        let log = third.log.lock().unwrap().clone();
        let closed: Vec<_> = (log.lines())
            .filter(|line| line.contains("ready_gate_closed"))
            .collect();
        assert_eq!(closed.len(), 1, "{log}");
        assert!(closed[0].contains("holder=\"first\""), "{log}");
        assert!(closed[0].contains("Drain"), "{log}");
    });
}

/// The bucket never answers the first look at the drain token, and answers the next one
/// at once. The client alone would wait 15 seconds for the first.
#[test]
fn a_look_at_the_bucket_that_hangs_does_not_keep_a_pod_unready() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let bucket = counting_s3::Bucket::serve(&root.path().join("objects.sqlite3"));
        let looks = AtomicUsize::new(0);
        bucket.slow_down(move |_, key| {
            let token = key.ends_with("drain/token.json");
            match token && looks.fetch_add(1, Ordering::SeqCst) == 0 {
                true => Duration::from_secs(120),
                false => Duration::ZERO,
            }
        });
        let env = [&POD[..], &bucket.env()[..]].concat();
        let node = Node::start_with(root.path(), "only", &env).await;
        let log = node.log.lock().unwrap().clone();
        let open = (log.lines()).find(|line| line.contains("ready_gate_open"));
        let waited = open.and_then(|line| line.split("waited_ms=").nth(1));
        let waited = waited.and_then(|rest| rest.split_whitespace().next());
        let waited: u64 = waited.expect("a time").parse().unwrap();
        assert!((5_000..12_000).contains(&waited), "{log}");
    });
}

/// A follower that hangs has the write and says nothing. The next flush to the bucket
/// is a minute away here, and the backstop too, so a write that is answered went to the
/// bucket because of the silence.
#[test]
fn a_write_beside_a_silent_follower_goes_to_the_bucket_at_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [
            ("CELLD_LOG_FLUSH_MS", "60000"),
            ("CELLD_LOG_EVICT_BACKSTOP_MS", "60000"),
            ("CELLD_LOG_HEDGE_MS", "0"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        assert_eq!(first.get("/0?put=a").await.unwrap(), (200, "a".into()));

        second.freeze(&store).await;
        let sent = Instant::now();
        assert_eq!(first.get("/0?put=b").await.unwrap(), (200, "a,b".into()));
        assert_eq!(first.get("/0?put=c").await.unwrap(), (200, "a,b,c".into()));
        assert!(
            sent.elapsed() < Duration::from_secs(8),
            "{:?}",
            sent.elapsed()
        );
        // It is slow and not gone.
        assert!(!first.logged("log ensemble degraded"));
        first.wait_for("flushed a bundle").await;
    });
}

/// Pass the connections of a node on, and hold back each piece of what it answers for
/// as many milliseconds as `delay` says at that moment.
fn slow_answers(to: String, delay: impl Fn() -> u64 + Clone + Send + 'static) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    listener.set_nonblocking(true).unwrap();
    tokio::spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        while let Ok((peer, _)) = listener.accept().await {
            let (to, delay) = (to.clone(), delay.clone());
            tokio::spawn(async move {
                let Ok(node) = TcpStream::connect(to).await else {
                    return;
                };
                let (mut asks, mut hears) = peer.into_split();
                let (mut answers, mut takes) = node.into_split();
                tokio::spawn(async move { tokio::io::copy(&mut asks, &mut takes).await });
                let mut piece = vec![0; 1 << 16];
                while let Ok(length @ 1..) = answers.read(&mut piece).await {
                    tokio::time::sleep(Duration::from_millis(delay())).await;
                    if hears.write_all(&piece[..length]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    address
}

/// A follower that is always slower than the wait would cost an upload for each write,
/// for good. After a few such writes the node takes it for slow and not for silent.
#[test]
fn a_follower_that_is_always_slow_costs_few_uploads() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let inner = free_address();
        let behind = slow_answers(inner.clone(), || 300);
        let env = [
            ("CELLD_LOG_EARLY_FLUSH_MS", "100"),
            ("CELLD_LOG_FLUSH_MS", "60000"),
            ("CELLD_LOG_EVICT_BACKSTOP_MS", "60000"),
            ("CELLD_LOG_HEDGE_MS", "0"),
        ];
        // Only a node of a real bucket may say where the others reach it.
        let front = SlowS3::serve(&store, |_, _, _| false);
        let env = [&env[..], &front.env()].concat();
        let at = [
            ("CELLD_INTERNAL_ADDR", &*inner),
            ("CELLD_ADVERTISE", &*behind),
        ];
        let slow = [&env[..], &at].concat();
        let (first, _second) = tokio::join!(
            Node::start_with(root.path(), "first", &env),
            Node::start_with(root.path(), "second", &slow)
        );
        first.wait_for("fleet acks enabled").await;
        let writes = 40;
        for _ in 0..writes {
            assert_eq!(first.get("/0?put=a").await.unwrap().0, 200);
        }
        let bundles = store.count("%log/first/%.ltxb");
        // Each of the first few asks up to three times while it is out.
        assert!((1..=20).contains(&bundles), "{bundles} for {writes} writes");
        assert!(!first.logged("log ensemble degraded"));
    });
}

/// Neither the follower nor the bucket has the write. The node asks the bucket at its
/// ordinary pace and not at that of the early uploads, and the write is answered when
/// the bucket takes it.
#[test]
fn a_bucket_that_refuses_is_not_asked_early() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let env = [
            ("CELLD_LOG_EARLY_FLUSH_MS", "50"),
            ("CELLD_LOG_EVICT_BACKSTOP_MS", "60000"),
            ("CELLD_LOG_HEDGE_MS", "0"),
        ];
        let start = |name| Node::start_with(root.path(), name, &env);
        let (first, second) = tokio::join!(start("first"), start("second"));
        first.wait_for("fleet acks enabled").await;
        assert_eq!(first.get("/0?put=a").await.unwrap().0, 200);

        second.freeze(&store).await;
        store.refuse_rows();
        let write = first
            .client
            .get(format!("http://{}/0?put=b", first.address));
        let write = tokio::spawn(write.send());
        tokio::time::sleep(Duration::from_secs(6)).await;
        let log = first.log.lock().unwrap().clone();
        let tries = log.matches("bundle put failed").count();
        // A tick each two seconds, and the one that the write asked for.
        assert!((1..=5).contains(&tries), "{tries} in 6 seconds\n{log}");
        store.accept_rows();
        assert_eq!(write.await.unwrap().unwrap().status(), 200);
    });
}
