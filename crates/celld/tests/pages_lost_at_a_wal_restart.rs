// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! What an object has written, and what another node restores of it from the bucket,
//! when the object writes while the replicator waits for its lock. See
//! `crates/ltx/tests/checkpoint_beside_a_busy_writer.rs`.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use futures_util::StreamExt as _;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"pages", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url), { storage } = this.ctx, { sql } = storage;
    const n = Number(url.searchParams.get("n")), wait = Number(url.searchParams.get("wait"));
    switch (url.pathname) {
      case "/fill":
        sql.exec("CREATE TABLE kept (id INTEGER PRIMARY KEY, version INTEGER, fill BLOB)");
        sql.exec(`WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < ${n})
                  INSERT INTO kept SELECT id, 0, randomblob(3900) FROM n`);
        break;
      case "/some":
        sql.exec("UPDATE kept SET version = version + 1 WHERE id <= ?", n);
        break;
      // One change of every row, and then a transaction that waits for something.
      case "/all-and-wait":
        sql.exec("UPDATE kept SET version = version + 1");
        await storage.transaction(async () => {
          sql.exec("UPDATE kept SET version = version + 1 WHERE id = 1");
          await scheduler.wait(wait);
        });
        break;
      // An import in parts, and what the application does behind each of them.
      case "/import":
        for (let part = 0; part < n; part++) {
          storage.transactionSync(() => {
            sql.exec("UPDATE kept SET version = version + 1, fill = randomblob(3900)");
          });
          for (let i = 0; i < 400; i++) sql.exec("UPDATE kept SET version = version + 1 WHERE id = ?", i % 5 + 1);
          await scheduler.wait(wait);
        }
        break;
    }
    const all = "SELECT count(*) n, sum(version) sum, sum(version * id) mark FROM kept";
    return Response.json(sql.exec(all).one());
  }
}
// Each try has a table of its own in the one database.
const d1 = async (DB, url) => {
  const table = `kept${url.searchParams.get("table")}`, n = Number(url.searchParams.get("n"));
  const some = (n) => DB.prepare(`UPDATE ${table} SET version = version + 1 WHERE id <= ${n}`);
  switch (url.pathname) {
    case "/d1/fill":
      await DB.batch([
        DB.prepare(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, version INTEGER, fill BLOB)`),
        DB.prepare(`WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 1500)
                    INSERT INTO ${table} SELECT id, 0, randomblob(3900) FROM n`),
      ]);
      break;
    case "/d1/some":
      await some(n).run();
      break;
    // A large batch, and a small one that has much to read.
    case "/d1/batches":
      await Promise.all([
        DB.batch([some(1500)]),
        DB.batch([
          some(1),
          DB.prepare(`WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < ${n})
                      SELECT sum(id) FROM n`),
        ]),
      ]);
      break;
  }
  const all = `SELECT count(*) n, sum(version) sum, sum(version * id) mark FROM ${table}`;
  return Response.json(await DB.prepare(all).first());
};
export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/d1/")) return d1(env.DB, url);
    const room = url.searchParams.get("room");
    return room ? env.ROOM.getByName(room).fetch(request) : new Response("ok");
  },
};
"#;

static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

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
    client: reqwest::Client,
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
    async fn start(root: &Path, name: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "warn")
            .env("CELLD_MAX_RSS_MB", "0")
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
            let line = (log.lines()).find_map(|line| line.strip_prefix("celld listening on "));
            if let Some(line) = line {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(60));
        let client = client.build().unwrap();
        Self {
            child,
            address,
            log,
            client,
        }
    }

    async fn ask(&self, path: &str) -> String {
        let started = Instant::now();
        loop {
            let url = format!("http://{}{path}", self.address);
            let reply = self.client.get(url).send().await.unwrap();
            let status = reply.status().as_u16();
            let body = reply.text().await.unwrap();
            if status == 200 {
                return body;
            }
            let log = self.log.lock().unwrap().clone();
            assert!(
                started.elapsed().as_secs() < 30,
                "{path}: {status} {body}\n{log}"
            );
            // A node that starts.
            assert!(status == 503, "{path}: {status} {body}\n{log}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }
}

/// Let `write` work on so many objects, or tables of one database. Returns how many of
/// them another node restores with other rows than they had.
async fn damaged<F: std::future::Future<Output = String>>(
    tries: usize,
    at_once: usize,
    write: impl Fn(Arc<Node>, usize) -> F,
    read: impl Fn(usize) -> String,
) -> usize {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    deploy(root).await;
    let node = Arc::new(Node::start(root, "first").await);
    let write = &write;
    let kept: Vec<(usize, String)> = futures_util::stream::iter(0..tries)
        .map(|n| {
            let node = node.clone();
            async move { (n, write(node, n).await) }
        })
        .buffer_unordered(at_once)
        .collect()
        .await;
    let Ok(node) = Arc::try_unwrap(node) else {
        unreachable!()
    };
    node.stop().await;
    let other = Node::start(root, "second").await;
    let mut damaged = 0;
    for (n, kept) in kept {
        let restored = other.ask(&read(n)).await;
        if restored != kept {
            eprintln!("{n}: {kept} was written, {restored} is restored");
            damaged += 1;
        }
    }
    damaged
}

fn tries() -> usize {
    std::env::var("CELLD_TRIES").map_or(6, |tries| tries.parse().unwrap())
}

fn run(test: impl std::future::Future<Output = usize>) {
    let damaged = RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(500), test).await })
        .expect("the test timed out");
    eprintln!("{damaged} of {} damaged", tries());
    assert_eq!(damaged, 0);
}

fn object(n: usize) -> String {
    format!("/?room={n}")
}

/// Two requests come at once: one whose rows make the replicator begin a checkpoint, and
/// one that changes all rows and then has a transaction that waits.
#[test]
fn a_transaction_that_waits_behind_a_large_commit_loses_no_row() {
    let write = |node: Arc<Node>, n: usize| async move {
        let wait = 940 + n % 7 * 30;
        node.ask(&format!("/fill?room={n}&n=1500")).await;
        node.ask(&format!("/some?room={n}&n=40")).await;
        let some = format!("/some?room={n}&n=140");
        tokio::join!(node.ask(&some), async {
            tokio::time::sleep(Duration::from_millis(3 + n as u64 % 4 * 6)).await;
            node.ask(&format!("/all-and-wait?room={n}&wait={wait}"))
                .await
        });
        node.ask(&object(n)).await
    };
    run(damaged(tries(), 3, write, object));
}

/// Parts of 16 MB, each with many small writes behind it.
#[test]
fn an_import_in_parts_loses_no_row() {
    let write = |node: Arc<Node>, n: usize| async move {
        node.ask(&format!("/fill?room={n}&n=4000")).await;
        node.ask(&format!("/some?room={n}&n=40")).await;
        node.ask(&format!("/import?room={n}&n=4&wait={}", n % 3 * 20))
            .await;
        node.ask(&object(n)).await
    };
    run(damaged(tries(), 2, write, object));
}

#[test]
fn a_long_batch_behind_a_large_one_loses_no_row() {
    let read = |n: usize| format!("/d1/read?table={n}");
    let write = move |node: Arc<Node>, n: usize| async move {
        node.ask(&format!("/d1/fill?table={n}")).await;
        node.ask(&format!("/d1/some?table={n}&n=40")).await;
        let some = format!("/d1/some?table={n}&n=140");
        tokio::join!(node.ask(&some), async {
            tokio::time::sleep(Duration::from_millis(3 + n as u64 % 4 * 6)).await;
            let steps = 1_000_000 + n % 10 * 300_000;
            node.ask(&format!("/d1/batches?table={n}&n={steps}")).await
        });
        node.ask(&read(n)).await
    };
    run(damaged(tries(), 1, write, read));
}
