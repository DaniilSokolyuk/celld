// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The bucket refuses every row, and the only follower fails for a moment.
//!
//! The follower is then the only proof of a write. A new log epoch has to wait
//! until the bucket holds the rows of the old one, so the node must go on with
//! the old epoch, or it acknowledges nothing until the bucket is back.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"outage", "main":"index.js", "no_bundle":true,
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
export class Room extends DurableObject {
  async fetch(request) {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
    const value = new URL(request.url).searchParams.get("put");
    if (value) sql.exec("INSERT INTO kept VALUES (?)", value);
    const rows = sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    return new Response(rows.map((row) => row.value).join());
  }
}
"#;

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
        let log = Log::default();
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let mut node = Self {
            child,
            address: String::new(),
            log,
        };
        node.wait_for("celld listening on ").await;
        let log = node.log.lock().unwrap().clone();
        let line = log
            .lines()
            .find_map(|line| line.strip_prefix("celld listening on "));
        node.address = line.unwrap().split_whitespace().next().unwrap().into();
        node
    }

    async fn wait_for(&self, text: &str) {
        let started = Instant::now();
        while !self.log.lock().unwrap().contains(text) {
            let log = self.log.lock().unwrap().clone();
            assert!(started.elapsed().as_secs() < 60, "no {text:?} in\n{log}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn signal(&self, signal: &str) {
        let pid = self.child.id().unwrap().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status().await;
        assert!(sent.unwrap().success());
    }

    async fn get(&self, path: &str) -> Option<String> {
        let client = reqwest::Client::builder().no_proxy();
        let client = client.timeout(Duration::from_secs(30)).build().unwrap();
        let url = format!("http://{}{path}", self.address);
        let reply = client.get(url).send().await.ok()?;
        if reply.status() != 200 {
            return None;
        }
        reply.text().await.ok()
    }
}

async fn follower_fails_while_the_bucket_refuses_rows() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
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

    let (mut first, second) = tokio::join!(Node::start(root, "first"), Node::start(root, "second"));
    first.wait_for("fleet acks enabled").await;
    assert_eq!(first.get("/before?put=x").await.unwrap(), "x");

    let sql = |sql: &str| {
        let db = rusqlite::Connection::open(&store).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.execute_batch(sql).unwrap();
    };
    sql(
        "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx%'
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
    );
    // The same cells before, during and after the failure of the follower.
    let mut kept = vec![String::new(); 6];
    for (cell, rows) in kept.iter_mut().enumerate() {
        *rows = first.get(&format!("/{cell}?put=a")).await.unwrap();
    }
    // One append may take 1.5 seconds. The lease of the follower lives longer.
    second.signal("-STOP").await;
    let frozen = async {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        second.signal("-CONT").await;
    };
    tokio::join!(first.get("/frozen?put=x"), frozen);
    first.wait_for("log ensemble degraded").await;
    let mut written = 0;
    for round in 0..3 {
        for (cell, rows) in kept.iter_mut().enumerate() {
            if let Some(now) = first.get(&format!("/{cell}?put={round}")).await {
                *rows = now;
                written += 1;
            }
        }
    }
    let log = first.log.lock().unwrap().clone();
    assert!(written >= 17, "only {written} of 18 writes:\n{log}");

    // Only the disk of the follower has these rows.
    first.child.kill().await.unwrap();
    sql("DROP TRIGGER refuse;");
    for (cell, rows) in kept.iter().enumerate() {
        let started = Instant::now();
        let found = loop {
            if let Some(found) = second.get(&format!("/{cell}")).await {
                break found;
            }
            assert!(started.elapsed() < Duration::from_secs(60), "cell {cell}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        assert_eq!(&found, rows, "cell {cell}");
    }
}

#[test]
fn writes_go_on_after_the_only_follower_failed_for_a_moment() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime.block_on(follower_fails_while_the_bucket_refuses_rows());
}
