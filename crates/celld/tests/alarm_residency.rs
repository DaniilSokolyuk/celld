// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An idle cell leaves memory, also when its alarm is far away and another
//! process armed it.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use futures_util::StreamExt;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const CONFIG: &str = r#"{
  "name":"alarms", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Room extends DurableObject {
  // An alarm that sets the next one, as a periodic job does.
  async alarm() {
    await this.ctx.storage.put("rings", ((await this.ctx.storage.get("rings")) ?? 0) + 1);
    await this.ctx.storage.setAlarm(Date.now() + 20_000);
  }
  async fetch(request) {
    const storage = this.ctx.storage;
    if (new URL(request.url).pathname === "/arm") {
      await storage.setAlarm(Date.now() + 86_400_000);
    }
    if (new URL(request.url).pathname === "/ring") await storage.setAlarm(Date.now() + 500);
    if (new URL(request.url).pathname === "/rings") return new Response(String(await storage.get("rings")));
    return new Response((await storage.getAlarm()) === null ? "none" : "armed");
  }
}

export default {
  fetch(request, env) {
    const name = new URL(request.url).search;
    return name ? env.ROOM.get(env.ROOM.idFromName(name)).fetch(request) : new Response("ok");
  },
};
"#;

async fn deploy(root: &Path) {
    deploy_version(root, 1).await;
}

async fn deploy_version(root: &Path, version: u32) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    let worker = format!("{WORKER}\nconst version = {version};\n");
    std::fs::write(root.join("index.js"), worker).unwrap();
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
    internal: String,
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
    async fn start(root: &Path, name: &str, env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            // Pressure on the test machine must not close the ready gate.
            .env("CELLD_MAX_RSS_MB", "0")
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
            tokio::time::sleep(Duration::from_millis(20)).await;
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
        let node = Self {
            child,
            address,
            internal,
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
        self.ask(&self.address, path).await
    }

    async fn ask(&self, address: &str, path: &str) -> reqwest::Result<(u16, String)> {
        let url = format!("http://{address}{path}");
        let response = self.client.get(url).send().await?;
        Ok((response.status().as_u16(), response.text().await?))
    }

    /// The objects in the node's memory.
    async fn rooms(&self) -> usize {
        let (_, state) = self.ask(&self.internal, "/state").await.unwrap();
        let state: serde_json::Value = serde_json::from_str(&state).unwrap();
        let cells = state["residents"].as_array().unwrap().iter();
        cells
            .filter(|cell| cell.as_str().unwrap().starts_with("Room:"))
            .count()
    }

    /// One request to each room, 16 at a time.
    async fn ask_all(&self, path: &str, rooms: usize) {
        futures_util::stream::iter(0..rooms)
            .for_each_concurrent(16, |room| async move {
                let reply = self.get(&format!("{path}?{room}")).await.unwrap();
                assert_eq!(reply, (200, "armed".into()));
            })
            .await;
    }

    async fn all_leave(&self, when: &str) {
        let started = Instant::now();
        while self.rooms().await > 0 {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{} stay in memory {when}\n{}",
                self.rooms().await,
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Wait until the node has logged `what` so often.
    async fn logs(&self, what: &str, times: usize) {
        let started = Instant::now();
        while self.log.lock().unwrap().matches(what).count() < times {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{what}\n{}",
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Stop the node as a rolling restart does.
    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }
}

/// The entry of a restored alarm is in the bucket already, but only the process
/// that wrote it knew. The core kept such a cell until its next request, idle
/// for however long and under memory pressure too: an object that is asked once
/// and has its alarm tomorrow never left.
#[test]
fn a_restored_cell_with_an_alarm_tomorrow_leaves_memory() {
    // Many at a time: the entry of some lands while the report of their request
    // waits for the core.
    const ROOMS: usize = 400;
    let test = async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_IDLE_EVICT_S", "2"),
            // The first node lets all its cells go at once when it stops.
            ("CELLD_RELEASES", "1000"),
        ];
        let first = Node::start(root.path(), "first", &env).await;
        first.ask_all("/arm", ROOMS).await;
        first.all_leave("on the node that armed them").await;
        first.stop().await;

        let second = Node::start(root.path(), "second", &env).await;
        second.ask_all("/", ROOMS).await;
        second
            .all_leave("after one request each on a new node")
            .await;
        // The alarm is still theirs.
        let reply = second.get("/?0").await.unwrap();
        assert_eq!(reply, (200, "armed".into()));
    };
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(240), test).await })
        .expect("the alarm test timed out");
}

/// The runtime tells of the alarm that a handler sets before its entry is
/// written. That word outlived the entry, so an object with a periodic alarm
/// never left.
#[test]
fn a_cell_that_arms_itself_in_its_alarm_leaves_memory() {
    const ROOMS: usize = 100;
    let test = async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [
            ("CELLD_IDLE_EVICT_S", "2"),
            ("CELLD_ALARM_RESIDENT_MS", "1000"),
        ];
        let node = Node::start(root.path(), "node", &env).await;
        node.ask_all("/ring", ROOMS).await;
        // Each has rung once, and rings again in 20 seconds.
        tokio::time::sleep(Duration::from_secs(1)).await;
        node.all_leave("after an alarm that set the next one").await;
        tokio::time::sleep(Duration::from_secs(22)).await;
        for room in 0..ROOMS {
            let (status, rings) = node.get(&format!("/rings?{room}")).await.unwrap();
            assert_eq!(status, 200, "{rings}");
            assert!(rings.parse::<u32>().unwrap() >= 2, "{room} rang {rings}");
        }
    };
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(240), test).await })
        .expect("the alarm test timed out");
}

/// A deployment starts the objects again in place. The new runtime does not know the
/// entry of the alarm, and nobody asked for it: an object stayed until its next request.
#[test]
fn a_cell_with_an_alarm_tomorrow_leaves_memory_after_a_deployment() {
    const ROOMS: usize = 50;
    let test = async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_IDLE_EVICT_S", "8"), ("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        node.ask_all("/arm", ROOMS).await;
        deploy_version(root.path(), 2).await;
        // Each has started twice.
        node.logs("cell runtime published", 2 * ROOMS).await;
        node.all_leave("after a deployment").await;
    };
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(120), test).await })
        .expect("the alarm test timed out");
}
