// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A node stops while the last work in its databases is a large rollback.
//!
//! The peer must open every database with its rows, whether the stopped node
//! handed the cell over or kept its owner record.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;

const CELLS: usize = 8;

const CONFIG: &str = r#"{
  "name":"cut", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
export default {
  fetch(request, env) {
    const name = new URL(request.url).searchParams.get("cell");
    return env.ROOM.get(env.ROOM.idFromName(name)).fetch(request);
  },
};
export class Room {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const { storage } = this.state;
    const { pathname } = new URL(request.url);
    if (pathname === "/put") {
      storage.sql.exec("CREATE TABLE kept (value TEXT)");
      storage.sql.exec("CREATE TABLE big (value BLOB)");
      storage.sql.exec("INSERT INTO kept VALUES ('kept')");
    }
    // The transaction is larger than the page cache, so it leaves pages in the
    // WAL after the last commit.
    if (pathname === "/rollback") {
      try {
        storage.transactionSync(() => {
          for (let i = 0; i < 400; i++)
            storage.sql.exec("INSERT INTO big VALUES (randomblob(65536))");
          throw new Error("undo");
        });
      } catch (error) {
        return new Response(error.message);
      }
    }
    const tables = storage.sql.exec(
      "SELECT name FROM sqlite_master WHERE name = 'kept'").toArray();
    if (!tables.length) return new Response("EMPTY");
    return new Response(storage.sql.exec("SELECT value FROM kept").one().value);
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
    child: Child,
    address: String,
    log: Arc<Mutex<String>>,
    captures: [JoinHandle<()>; 2],
}

fn capture(
    output: impl AsyncRead + Send + Unpin + 'static,
    log: Arc<Mutex<String>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut log = log.lock().unwrap();
            log.push_str(&line);
            log.push('\n');
        }
    })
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
            .env("CELLD_SHUTDOWN_TOTAL_MS", "8000")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        let captures = [
            capture(child.stdout.take().unwrap(), log.clone()),
            capture(child.stderr.take().unwrap(), log.clone()),
        ];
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
            captures,
        };
        node.wait_for_health(200).await;
        node
    }

    async fn get(&self, path: &str) -> Reply {
        get(format!("http://{}{path}", self.address)).await
    }

    async fn wait_for_health(&self, status: u16) {
        while self.get("/.well-known/celld/health").await.unwrap().0 != status {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Send SIGTERM, and return after the node starts to drain.
    async fn terminate(&self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.wait_for_health(503).await;
    }

    /// Wait for the exit, and return the complete log.
    async fn exit(mut self) -> String {
        let status = self.child.wait().await.unwrap();
        for capture in self.captures {
            capture.await.unwrap();
        }
        let log = self.log.lock().unwrap().clone();
        assert!(status.success(), "{status}\n{log}");
        log
    }
}

type Reply = reqwest::Result<(u16, String)>;

async fn get(url: String) -> Reply {
    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client.get(url).send().await?;
    Ok((response.status().as_u16(), response.text().await?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_keeps_the_rows_after_a_rollback_and_a_stop() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    deploy(root).await;
    let owner = Node::start(root, "owner").await;
    let peer = Node::start(root, "peer").await;
    for cell in 0..CELLS {
        let put = owner.get(&format!("/put?cell={cell}")).await.unwrap();
        assert_eq!(put, (200, "kept".into()));
        let undo = owner.get(&format!("/rollback?cell={cell}")).await.unwrap();
        assert_eq!(undo, (200, "undo".into()));
    }

    owner.terminate().await;
    let log = owner.exit().await;

    // The peer reaches a cell that kept its record when the owner's lease
    // expires, and recovers the owner's log first.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    for cell in 0..CELLS {
        let path = format!("/get?cell={cell}");
        let reply = loop {
            let reply = peer.get(&path).await.unwrap();
            if reply.0 == 200 || std::time::Instant::now() > deadline {
                break reply;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        assert_eq!(reply, (200, "kept".into()), "{log}");
    }
}
