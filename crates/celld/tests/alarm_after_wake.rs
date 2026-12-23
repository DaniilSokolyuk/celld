// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The alarms that a node leaves behind when it stops.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime};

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
  "name":"alarms", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {}
export default { fetch() { return new Response("ok"); } };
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
        let address = loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            let listening = log
                .lines()
                .find_map(|line| line.strip_prefix("celld listening on "));
            if let Some(line) = listening {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap();
        let node = Self {
            child,
            address,
            client,
        };
        while node.get("/.well-known/celld/health").await.0 != 200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node
    }

    async fn get(&self, path: &str) -> (u16, String) {
        let url = format!("http://{}{path}", self.address);
        let response = self.client.get(url).send().await.unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    /// Stop the node as an orchestrator does.
    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }
}

fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    now.unwrap().as_millis() as u64
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(300), test).await })
        .expect("the alarm test timed out");
}

/// The node that looks for the alarms of the whole fleet, and until when.
async fn waker(root: &Path) -> Option<(String, u64)> {
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
    let (record, _) = bucket.get("wake/waker.json").await.unwrap()?;
    let record: serde_json::Value = serde_json::from_slice(&record).unwrap();
    let node = record["node"].as_str().unwrap().to_owned();
    Some((node, record["expires_ms"].as_u64().unwrap()))
}

async fn waker_is(root: &Path, node: &str, seconds: u64) {
    let started = Instant::now();
    loop {
        let waker = waker(root).await;
        if matches!(&waker, Some((holder, expires_ms)) if holder == node && *expires_ms > now_ms())
        {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(seconds),
            "{waker:?} is not {node}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Only one node looks for the alarms that are nobody's. The record of a node
/// that stopped kept the others from it for three ticks.
#[test]
fn a_peer_takes_the_waker_role_when_its_holder_stops() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_WAKER_TICK_MS", "10000")];
        let first = Node::start(root.path(), "first", &env).await;
        waker_is(root.path(), "first", 15).await;
        let second = Node::start(root.path(), "second", &env).await;
        // The first one looks for peers in a sample that is up to 5 s old.
        tokio::time::sleep(Duration::from_secs(6)).await;
        first.stop().await;
        waker_is(root.path(), "second", 2).await;

        second.stop().await;
        assert_eq!(waker(root.path()).await, Some(("second".into(), 0)));
    });
}
