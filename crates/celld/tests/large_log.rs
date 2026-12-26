// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The log of a dead node that is larger than the memory of its neighbour.

use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"large", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export default {
  fetch(request, env) {
    const [, room] = new URL(request.url).pathname.split("/");
    return env.ROOM.get(env.ROOM.idFromName(room)).fetch(request);
  },
};
const digest = async (bytes) =>
  new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)).toHex();
export class Room extends DurableObject {
  async fetch(request) {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS kept (id INTEGER PRIMARY KEY, value BLOB)");
    const size = Number(new URL(request.url).searchParams.get("put"));
    if (size) {
      const value = new Uint8Array(size);
      for (let at = 0; at < size; at += 65536)
        crypto.getRandomValues(value.subarray(at, at + 65536));
      sql.exec("INSERT INTO kept (value) VALUES (?)", value);
      return new Response(await digest(value));
    }
    const digests = [];
    const { rows } = sql.exec("SELECT count(*) AS rows FROM kept").one();
    for (let id = 1; id <= rows; id++)
      digests.push(await digest(sql.exec("SELECT value FROM kept WHERE id = ?", id).one().value));
    const check = sql.exec("PRAGMA quick_check").toArray();
    return Response.json({ digests, check: Object.values(check[0])[0] });
  }
}
"#;

/// What a node of 256 MiB takes for the start of its shedding, from which it
/// derives how many rows it holds at once.
const CEILING_MB: &str = "204";
const ROW: usize = 1_000_000;
const CELLS: usize = 4;
/// What the leader may take more than before the outage, for 160 MB of rows. With one bundle
/// of them in memory a debug build took 160 to 290 MB, and with all of them 700 to 1000.
const LEADER_GROWS_MB: u64 = 450;
/// An idle node of a debug build has about 100 MB.
const FOLLOWER_MB: u64 = 350;

type Log = Arc<Mutex<String>>;

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Log) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

struct Node {
    child: Child,
    address: String,
    log: Log,
    peak_mb: Arc<AtomicU64>,
    before_mb: u64,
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
            .env("CELLD_MAX_RSS_MB", CEILING_MB)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Log::default();
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let peak_mb = Arc::new(AtomicU64::new(0));
        let (pid, peak) = (child.id().unwrap().to_string(), peak_mb.clone());
        std::thread::spawn(move || loop {
            let mut ps = std::process::Command::new("ps");
            let answer = ps.args(["-o", "rss=", "-p", &pid]).output().unwrap();
            let kib = String::from_utf8(answer.stdout).unwrap();
            let Ok(kib) = kib.trim().parse::<u64>() else {
                return;
            };
            peak.fetch_max(kib / 1024, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(20));
        });
        let mut node = Self {
            child,
            address: String::new(),
            log,
            peak_mb,
            before_mb: 0,
        };
        node.wait_for("celld listening on ").await;
        let log = node.log();
        let line = log
            .lines()
            .find_map(|line| line.strip_prefix("celld listening on "));
        node.address = line.unwrap().split_whitespace().next().unwrap().into();
        node
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    async fn wait_for(&self, text: &str) {
        let started = Instant::now();
        while !self.log.lock().unwrap().contains(text) {
            let log = self.log();
            assert!(started.elapsed().as_secs() < 90, "no {text:?} in\n{log}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn get(&self, path: &str) -> Option<String> {
        let client = reqwest::Client::builder().no_proxy();
        let client = client.timeout(Duration::from_secs(60)).build().unwrap();
        let url = format!("http://{}{path}", self.address);
        let reply = client.get(url).send().await.ok()?;
        if reply.status() != 200 {
            return None;
        }
        reply.text().await.ok()
    }
}

async fn deploy(root: &Path) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let store = root.join("objects.sqlite3");
    let bucket = celld::dev::open_local_bucket(&store).unwrap();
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

fn sql(root: &Path, sql: &str) {
    let db = rusqlite::Connection::open(root.join("objects.sqlite3")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    db.execute_batch(sql).unwrap();
}

fn run(test: impl std::future::Future<Output = ()>) {
    static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        celld::asyncrt::set_host_handle(runtime.handle().clone());
        runtime
    });
    RUNTIME.block_on(test);
}

/// A pair in an outage of the store: the digest of every acknowledged row, by
/// cell, while the follower has the only copy of them. The most that the leader took of the
/// memory before is in `before_mb`.
async fn write_in_an_outage(root: &Path, rows: usize) -> (Node, Node, Vec<Vec<String>>) {
    deploy(root).await;
    let (mut leader, follower) =
        tokio::join!(Node::start(root, "first"), Node::start(root, "second"));
    leader.wait_for("fleet acks enabled").await;
    let mut kept = vec![Vec::new(); CELLS];
    for (cell, digests) in kept.iter_mut().enumerate() {
        digests.push(leader.get(&format!("/{cell}?put=10")).await.unwrap());
    }
    leader.before_mb = leader.peak_mb.load(Ordering::SeqCst);
    sql(
        root,
        "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx%'
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
    );
    for _ in 0..rows.div_ceil(CELLS) {
        let puts = (0..CELLS).map(|cell| {
            let path = format!("/{cell}?put={ROW}");
            let leader = &leader;
            async move { leader.get(&path).await }
        });
        let answers = futures_util::future::join_all(puts).await;
        for (digests, answer) in kept.iter_mut().zip(answers) {
            digests.push(answer.unwrap_or_else(|| panic!("a write failed:\n{}", leader.log())));
        }
    }
    (leader, follower, kept)
}

/// Every acknowledged row, with its bytes, in a database that is whole.
async fn assert_kept(node: &Node, kept: &[Vec<String>]) {
    let started = Instant::now();
    for (cell, digests) in kept.iter().enumerate() {
        let found = loop {
            if let Some(found) = node.get(&format!("/{cell}")).await {
                break found;
            }
            assert!(started.elapsed().as_secs() < 120, "{}", node.log());
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        let found: serde_json::Value = serde_json::from_str(&found).unwrap();
        assert_eq!(found["check"], "ok", "cell {cell}");
        assert_eq!(found["digests"], serde_json::json!(digests), "cell {cell}");
    }
}

const RECOVERED: &str = "node log recovered and sealed";

/// Neither node may hold the backlog: the leader while the store takes nothing,
/// and the follower while it recovers the log of the leader.
#[test]
fn a_log_larger_than_the_memory_is_written_and_recovered() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (mut leader, follower, kept) = write_in_an_outage(root, 160).await;
        let leading = leader.peak_mb.load(Ordering::SeqCst) - leader.before_mb;
        leader.child.kill().await.unwrap();
        sql(root, "DROP TRIGGER refuse;");
        follower.wait_for(RECOVERED).await;
        let recovering = follower.peak_mb.load(Ordering::SeqCst);
        let before = leader.before_mb;
        eprintln!("the leader took {leading} MB over {before}, and the follower {recovering} MB");
        assert_kept(&follower, &kept).await;
        assert!(
            leading < LEADER_GROWS_MB,
            "the leader took {leading} MB over {before}"
        );
        assert!(
            recovering < FOLLOWER_MB,
            "the follower held {recovering} MB"
        );
    });
}

/// The process that recovers is killed when a part of the rows is in the store,
/// and it has the only copy of the others. It starts again on its disk.
#[test]
fn a_recovery_that_is_killed_in_the_middle_goes_on() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (mut leader, mut follower, kept) = write_in_an_outage(root, 100).await;
        leader.child.kill().await.unwrap();
        let objects = || {
            let db = rusqlite::Connection::open(root.join("objects.sqlite3")).unwrap();
            db.busy_timeout(Duration::from_secs(10)).unwrap();
            let count = "SELECT count(*) FROM objects WHERE key LIKE '%.ltx'";
            db.query_row(count, [], |row| row.get::<_, i64>(0)).unwrap()
        };
        let before = objects();
        sql(root, "DROP TRIGGER refuse;");
        let started = Instant::now();
        while objects() < before + 6 {
            assert!(started.elapsed().as_secs() < 90, "{}", follower.log());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        follower.child.kill().await.unwrap();
        assert!(!follower.log().contains(RECOVERED), "it was too late");
        let follower = Node::start(root, "second").await;
        assert_kept(&follower, &kept).await;
        assert!(follower.log().contains(RECOVERED), "{}", follower.log());
    });
}
