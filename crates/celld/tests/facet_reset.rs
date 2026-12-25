// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A reset discards an object and its open facet while only the node log holds
//! the facet's last rows. The object then activates without its facet and moves
//! to the other node. The facet must open there with its rows.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const CONFIG: &str = r#"{
  "name":"facets", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOT","class_name":"Root"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Root", "Child"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const use = (sql, value) => {
  sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  if (value) sql.exec("INSERT INTO kept VALUES (?)", value);
  const rows = sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
  return rows.map((row) => row.value).join();
};

export class Child extends DurableObject {
  use(value) { return use(this.ctx.storage.sql, value); }
}

export class Root extends DurableObject {
  async fetch(request) {
    const { pathname, searchParams } = new URL(request.url);
    const value = searchParams.get("put");
    if (pathname === "/root") return new Response(use(this.ctx.storage.sql, value));
    const child = this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
    return new Response(await child.use(value));
  }
}

export default {
  fetch(request, env) { return env.ROOT.get(env.ROOT.idFromName("one")).fetch(request); },
};
"#;

/// The local bucket, whose objects are the rows of one SQLite table.
struct Store(PathBuf);

impl Store {
    fn execute(&self, sql: &str) {
        let db = rusqlite::Connection::open(&self.0).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.execute_batch(sql).unwrap();
    }

    /// Refuse the objects whose key matches `pattern`, until `accept`.
    fn refuse(&self, name: &str, pattern: &str) {
        self.execute(&format!(
            "CREATE TRIGGER {name} BEFORE INSERT ON objects WHEN NEW.key LIKE '{pattern}'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;"
        ));
    }

    fn accept(&self, name: &str) {
        self.execute(&format!("DROP TRIGGER {name}"));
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

impl Node {
    /// Start a node with a name, a disk and an address of its own.
    async fn start(root: &Path, name: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "1")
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

    fn logged(&self, text: &str) -> bool {
        self.log.lock().unwrap().contains(text)
    }

    async fn wait_for(&self, text: &str) {
        let started = Instant::now();
        while !self.logged(text) {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "no {text:?} in\n{}",
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn signal(&self, signal: &str) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args([signal, &pid]).status().await;
        assert!(kill.unwrap().success());
    }

    /// Stop the node as a rolling restart does, and return its log.
    async fn stop(mut self) -> String {
        self.signal("-TERM").await;
        self.child.wait().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let log = self.log.lock().unwrap().clone();
        log
    }

    /// Read a path until it answers. An error is a cell that is still being
    /// recovered. The write that failed can be there too, after the others.
    async fn assert_rows(&self, path: &str, rows: &str) {
        let started = Instant::now();
        loop {
            let reply = self.get(path).await;
            if let Ok((200, body)) = &reply {
                assert!(body.starts_with(rows), "{path} lost {rows}: {body:?}");
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(40),
                "{path}: {reply:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(120), test).await })
        .expect("the test timed out");
}

#[test]
fn a_facet_keeps_its_rows_after_a_reset_and_a_move() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path()).await;
        let (first, second) = tokio::join!(
            Node::start(root.path(), "first"),
            Node::start(root.path(), "second")
        );
        first.wait_for("fleet acks enabled").await;
        store.refuse("cells", "%cells/%/ltx/%");
        assert_eq!(first.get("/root?put=a").await.unwrap(), (200, "a".into()));
        assert_eq!(first.get("/child?put=b").await.unwrap(), (200, "b".into()));

        // With the follower paused and no bundle accepted, no proof completes,
        // so the next write fails and resets the object.
        store.refuse("bundles", "log/%");
        second.signal("-STOP").await;
        let reply = first.get("/root?put=unproven").await;
        second.signal("-CONT").await;
        let (status, body) = reply.unwrap();
        assert!(
            status == 500 && body.contains("whether its writes are kept is not known"),
            "{body}"
        );
        store.accept("bundles");
        store.accept("cells");

        first.assert_rows("/root", "a").await;
        let log = first.stop().await;
        assert!(log.contains("cell_handoff_accepted"), "{log}");
        second.assert_rows("/root", "a").await;
        second.assert_rows("/child", "b").await;
    });
}
