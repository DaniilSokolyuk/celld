// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A node that stops while an SQL statement runs.
//!
//! The stop cuts a handler between two turns of its isolate, and a statement is within
//! one. The node waited for it until its time was over, and left every object of the
//! isolate behind: the next owner had to wait for the end of the lease.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const CONFIG: &str = r#"{
  "name":"stopsql", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const ENDLESS = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) ";
const COUNT = ENDLESS + "SELECT count(*) FROM c";
const FILL = ENDLESS + "INSERT INTO kept SELECT x FROM c";

const say = (error) =>
  new Response([error.message, error.retryable, error.durableObjectReset].join(), { status: 500 });

export default {
  async fetch(request, env) {
    const [, room, how] = new URL(request.url).pathname.split("/");
    console.log(`asked to ${how}`);
    if (room !== "d1") return env.ROOM.getByName(room).fetch(request);
    const { DB } = env;
    switch (how) {
      case "write": await DB.exec("CREATE TABLE IF NOT EXISTS kept (x)");
        await DB.prepare("INSERT INTO kept VALUES ('before')").run(); break;
      case "select": await DB.prepare(COUNT).run(); break;
      case "exec": await DB.exec(FILL); break;
      case "batch": await DB.batch([
        DB.prepare("INSERT INTO kept VALUES ('batch')"), DB.prepare(FILL)]); break;
      case "caught": try { await DB.prepare(COUNT).run(); } catch (error) { return say(error); }
    }
    const { results } = await DB.prepare("SELECT x FROM kept").all();
    return new Response(results.map((row) => row.x).join());
  },
};

export class Room extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (x)");
  }
  rows() { return this.sql.exec("SELECT x FROM kept").toArray().map((row) => row.x).join(); }
  put(x) { this.sql.exec("INSERT INTO kept VALUES (?)", x); }
  async fetch(request) {
    const [, , how] = new URL(request.url).pathname.split("/");
    const { storage } = this.ctx;
    const fill = () => { this.put("in"); this.sql.exec(FILL); };
    if (how !== "read") this.put(how === "write" ? "before" : "own");
    switch (how) {
      case "select": this.sql.exec(COUNT); break;
      case "cursor": this.sql.exec(ENDLESS + "SELECT x FROM c WHERE x = 1 OR x < 0").toArray(); break;
      // Neither a catch nor a finally keeps it alive.
      case "loop": for (;;) { try { for (;;) {} } catch {} finally { continue; } }
      case "loop-in-transaction":
        storage.transactionSync(() => { this.put("in"); for (;;) {} });
      case "again": for (;;) try { this.sql.exec(COUNT); } catch {}
      case "short": for (;;) this.sql.exec("SELECT count(*) FROM kept").one();
      case "ingest": this.sql.ingest(FILL + ";"); break;
      case "sync": storage.transactionSync(fill); break;
      case "async": await storage.transaction(async () => fill()); break;
      case "caught": try { this.sql.exec(COUNT); } catch (error) { return say(error); }
      case "caught-in-transaction":
        try { storage.transactionSync(fill); } catch (error) { return say(error); }
      case "fault": try { this.sql.exec(COUNT); } catch { throw new Error("a fault of the application"); }
      case "alarm": await storage.setAlarm(Date.now()); break;
    }
    return new Response(this.rows());
  }
  alarm() {
    const again = this.rows().includes("rang");
    this.put("rang");
    if (!again) this.sql.exec(COUNT);
  }
}
"#;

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

    /// The cells whose record names `node`.
    fn owned_by(&self, node: &str) -> usize {
        let sql = "SELECT count(*) FROM objects WHERE key LIKE '%cells/%/own.json'
                   AND json_extract(CAST(body AS TEXT), '$.node') = ?1";
        self.with(|db| db.query_row(sql, [node], |row| row.get(0)))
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
    /// Start the process of a node, which writes its output to the log.
    fn spawn(root: &Path, name: &str, env: &[(&str, &str)]) -> (Child, Arc<Mutex<String>>) {
        let node = Command::new(env!("CARGO_BIN_EXE_celld"));
        Self::spawn_command(node, root, name, env)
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

    async fn wait_for(&self, text: &str) {
        self.wait_within(text, 30).await;
    }

    async fn wait_within(&self, text: &str, seconds: u64) {
        logged_within(&self.log, text, seconds).await;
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
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(150), test).await })
        .expect("the test timed out");
}

/// Stop a node while `/{cell}/{how}` runs a statement without an end. The object of the
/// statement and its neighbours leave in time and have these rows on the next node.
/// Returns the header `x-celld-error` and the body of the answer.
async fn stopped_under(cell: &str, how: &str, rows: &str) -> (Option<String>, String) {
    let root = tempfile::tempdir().unwrap();
    let store = deploy(root.path()).await;
    // The handlers have ten seconds of this.
    let env = [("CELLD_SHUTDOWN_TOTAL_MS", "16000")];
    let first = Node::start_with(root.path(), "first", &env).await;
    for cell in [cell, "near", "nearer"] {
        let reply = first.get(&format!("/{cell}/write")).await.unwrap();
        assert_eq!(reply, (200, "before".into()));
    }
    let second = Node::start_with(root.path(), "second", &env).await;
    first.wait_for("fleet acks enabled").await;
    assert_eq!(store.owned_by("first"), 3);

    let url = format!("http://{}/{cell}/{how}", first.address);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let answer = tokio::spawn(async move {
        let reply = client.get(url).send().await.unwrap();
        let mark = reply.headers().get("x-celld-error");
        let mark = mark.map(|mark| mark.to_str().unwrap().to_owned());
        (mark, reply.text().await.unwrap())
    });
    // On a busy machine the request can need seconds to the node.
    first.wait_for(&format!("asked to {how}")).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let log = first.stop().await;
    assert_eq!(store.owned_by("first"), 0, "the node kept objects\n{log}");
    assert!(!log.contains("shutdown_handoff_stalled"), "{log}");
    assert!(!log.contains("celld-cut-by-stop"), "{log}");
    for (cell, rows) in [(cell, rows), ("near", "before"), ("nearer", "before")] {
        let started = Instant::now();
        let path = format!("/{cell}/read");
        // The answer of the object that an alarm wakes can come before the alarm.
        while second.get(&path).await.unwrap() != (200, rows.into()) {
            let reply = second.get(&path).await.unwrap();
            assert!(started.elapsed() < Duration::from_secs(20), "{reply:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    answer.await.unwrap()
}

const TEXT: &str = "the node stops and interrupted the SQL statement, whose writes are undone";

/// The application lets the error through, so the stop has given the answer.
async fn assert_cut(cell: &str, how: &str, rows: &str) {
    let (mark, body) = stopped_under(cell, how, rows).await;
    assert_eq!(mark.as_deref(), Some("stopped"), "{how}: {body}");
    // The handler needs one more turn after the statement for its `await`. The stop cuts it
    // at the same moment, and says so itself if it comes first.
    let cut = "the node stops the object; the call ran and did not finish";
    let first = how == "async" && body.contains(cut);
    assert!(first || body.contains(TEXT), "{how}: {body}");
}

#[test]
fn a_stop_ends_a_statement_of_d1() {
    run(async {
        tokio::join!(
            assert_cut("d1", "select", "before"),
            assert_cut("d1", "exec", "before"),
            assert_cut("d1", "batch", "before"),
        );
    });
}

/// What the object wrote before the statement is kept.
#[test]
fn a_stop_ends_a_statement_of_an_object() {
    run(async {
        tokio::join!(
            assert_cut("room", "select", "before,own"),
            assert_cut("room", "cursor", "before,own"),
            assert_cut("room", "ingest", "before,own"),
        );
    });
}

#[test]
fn a_stop_undoes_the_transaction_of_the_statement() {
    run(async {
        tokio::join!(
            assert_cut("room", "sync", "before,own"),
            assert_cut("room", "async", "before,own"),
            // The database cannot answer any more, whatever the application says.
            assert_cut("room", "caught-in-transaction", "before,own"),
        );
    });
}

/// The turn goes on between two statements, or without one.
#[test]
fn a_stop_ends_a_loop() {
    run(async {
        tokio::join!(
            assert_mark("loop"),
            assert_mark("loop-in-transaction"),
            assert_mark("again"),
            assert_mark("short"),
        );
    });
}

async fn assert_mark(how: &str) {
    let (mark, body) = stopped_under("room", how, "before,own").await;
    assert_eq!(mark.as_deref(), Some("stopped"), "{how}: {body}");
}

/// A caller can tell the stop from a fault of the application, which stays one.
#[test]
fn an_application_that_catches_the_error_answers_itself() {
    run(async {
        let (d1, object, fault) = tokio::join!(
            stopped_under("d1", "caught", "before"),
            stopped_under("room", "caught", "before,own"),
            stopped_under("room", "fault", "before,own"),
        );
        assert_eq!(d1, (None, format!("D1_ERROR: {TEXT},true,true")));
        assert_eq!(object.0, None);
        assert!(object.1.starts_with("SQL error: "), "{object:?}");
        assert!(
            object.1.ends_with(&format!("{TEXT},true,true")),
            "{object:?}"
        );
        assert_eq!(fault.0.as_deref(), Some("worker"), "{fault:?}");
        assert!(fault.1.contains("a fault of the application"), "{fault:?}");
    });
}

/// The next owner runs the alarm again.
#[test]
fn a_stop_ends_a_statement_of_an_alarm() {
    run(async {
        let answer = stopped_under("room", "alarm", "before,own,rang,rang").await;
        assert_eq!(answer.0, None, "{answer:?}");
    });
}

/// A call to the database that waits behind the statement hears of the stop too.
#[test]
fn a_call_behind_the_statement_is_cut_by_the_stop() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_SHUTDOWN_TOTAL_MS", "16000")];
        let node = Node::start_with(root.path(), "alone", &env).await;
        assert_eq!(node.get("/d1/write").await.unwrap().0, 200);
        let ask = |path: &str| {
            let url = format!("http://{}{path}", node.address);
            tokio::spawn(async move {
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                let reply = client.get(url).send().await.unwrap();
                let mark = reply.headers().get("x-celld-error").cloned();
                (reply.status().as_u16(), mark, reply.text().await.unwrap())
            })
        };
        let first = ask("/d1/select");
        node.wait_for("asked to select").await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let behind = ask("/d1/read");
        node.wait_for("asked to read").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let log = node.stop().await;
        for answer in [first, behind] {
            let (status, mark, body) = answer.await.unwrap();
            let cut = mark.is_some_and(|mark| mark == "stopped");
            assert!(
                cut || (status, &*body) == (200, "before"),
                "{status} {body}\n{log}"
            );
        }
    });
}
