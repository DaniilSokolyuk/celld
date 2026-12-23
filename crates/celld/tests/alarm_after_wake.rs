// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The alarms that a node leaves behind when it stops, and what it takes for the
//! next node to ring them on time.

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
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "triggers":{"crons":["* * * * *"]},
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[{"queue":"jobs","max_batch_timeout":0}]
  },
  "workflows":[{"binding":"NAP","name":"nap","class_name":"Nap"}]
}"#;

/// Whatever has a time says in the log of its node how late it came.
const WORKER: &str = r#"
import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";

const rang = (name, at) => console.log(`rang ${name} ${Date.now() - at} late`);

export class Room extends DurableObject {
  async arm(name, at) {
    await this.ctx.storage.put({ name, at });
    await this.ctx.storage.setAlarm(at);
  }
  async alarm() {
    const stored = await this.ctx.storage.get(["name", "at"]);
    rang(stored.get("name"), stored.get("at"));
  }
}

export class Nap extends WorkflowEntrypoint {
  async run(event, step) {
    await step.sleepUntil("nap", event.payload.at);
    await step.do("wake", async () => rang("workflow", event.payload.at));
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== "/arm") return new Response("ok");
    const [name, at] = [url.searchParams.get("name"), Number(url.searchParams.get("at"))];
    if (name === "workflow") await env.NAP.create({ params: { at } });
    else if (name === "queue") {
      const delaySeconds = Math.ceil((at - Date.now()) / 1000);
      await env.JOBS.send(Date.now() + delaySeconds * 1000, { delaySeconds });
    } else await env.ROOM.getByName(name).arm(name, at);
    return new Response("armed");
  },
  queue(batch) {
    rang("queue", batch.messages[0].body);
  },
  scheduled(controller) {
    rang("cron", controller.scheduledTime);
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
            log,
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

    async fn arm(&self, name: &str, at_ms: u64) {
        let reply = self.get(&format!("/arm?name={name}&at={at_ms}")).await;
        assert_eq!(reply, (200, "armed".into()));
    }

    /// How late the alarm of `name` rang, in milliseconds.
    fn rang(&self, name: &str) -> Option<i64> {
        let log = self.log.lock().unwrap();
        let (_, after) = log.split_once(&format!("rang {name} "))?;
        after.split(' ').next()?.parse().ok()
    }

    async fn late(&self, name: &str, seconds: u64) -> i64 {
        let started = Instant::now();
        loop {
            if let Some(late) = self.rang(name) {
                return late;
            }
            assert!(
                started.elapsed() < Duration::from_secs(seconds),
                "{name} did not ring\n{}",
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Kill the node, as an out-of-memory kill does.
    async fn kill(mut self) {
        self.child.kill().await.unwrap();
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

/// Nothing rings early, and a start of the cell is all that it may be late.
fn assert_on_time(name: &str, late_ms: i64) {
    assert!((0..2_000).contains(&late_ms), "{name} rang {late_ms} late");
}

/// Two seconds after the next minute that begins in `least_s` seconds or later.
/// A scan finds an alarm by its minute, so none finds this one before then
/// unless it looks ahead.
fn in_a_later_minute(least_s: u64) -> u64 {
    (now_ms() + least_s * 1_000).next_multiple_of(60_000) + 2_000
}

/// The scan of a new node knew only what was due already, and the next one came
/// a minute later. Until then nobody knew the alarm of a node that stopped.
#[test]
fn an_alarm_that_is_due_soon_after_a_start_rings_on_time() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let first = Node::start(root.path(), "first", &[]).await;
        let at_ms = in_a_later_minute(15);
        let names = ["alarm", "queue", "workflow"];
        for name in names {
            first.arm(name, at_ms).await;
        }
        first.stop().await;

        let second = Node::start(root.path(), "second", &[]).await;
        assert!(now_ms() + 3_000 < at_ms, "the machine is too slow");
        for name in names.into_iter().chain(["cron"]) {
            assert_on_time(name, second.late(name, 90).await);
        }
    });
}

/// The cell that the scan starts ahead is idle until its alarm. Here it leaves
/// memory again, and the node still has its timer.
#[test]
fn a_cell_that_is_started_ahead_and_leaves_again_rings_on_time() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let first = Node::start(root.path(), "first", &[]).await;
        let at_ms = in_a_later_minute(20) + 10_000;
        first.arm("alarm", at_ms).await;
        first.stop().await;

        let env = [
            ("CELLD_IDLE_EVICT_S", "1"),
            ("CELLD_ALARM_RESIDENT_MS", "1000"),
        ];
        let second = Node::start(root.path(), "second", &env).await;
        assert_on_time("alarm", second.late("alarm", 100).await);
        let log = second.log.lock().unwrap();
        assert_eq!(log.matches("rang alarm").count(), 1, "{log}");
    });
}

/// A peer takes the cells of a node that stops and leaves them out of memory. The
/// one that is asked to look for the alarms of the fleet can be another peer, and
/// that one leaves the cells of a live node alone.
#[test]
fn an_alarm_rings_on_time_on_a_peer_of_a_node_that_stops() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let first = Node::start(root.path(), "first", &[]).await;
        let second = Node::start(root.path(), "second", &[]).await;
        let third = Node::start(root.path(), "third", &[]).await;
        // The minute of the alarms has begun, so no scan of it is to come.
        let minute_ms = (now_ms() + 1_000).next_multiple_of(60_000);
        tokio::time::sleep(Duration::from_millis(minute_ms + 1_000 - now_ms())).await;
        let at_ms = now_ms() + 12_000;
        let names: Vec<_> = (0..12).map(|room| format!("alarm-{room}")).collect();
        for name in &names {
            first.arm(name, at_ms).await;
        }
        first.stop().await;
        for name in &names {
            let late = celld::asyncrt::select! {
                late = second.late(name, 90) => late,
                late = third.late(name, 90) => late,
            };
            assert_on_time(name, late);
        }
    });
}

/// A node that is killed cannot give the waker role back. The one that comes in
/// its place has another name and started at once, when the lease of the dead one
/// was still valid, so its first scan left the cells alone.
#[test]
fn an_alarm_rings_on_time_after_its_node_was_killed_with_the_waker_role() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_WAKER_TICK_MS", "20000")];
        let first = Node::start(root.path(), "first", &env).await;
        waker_is(root.path(), "first", 25).await;
        // The kill comes 30 seconds before the minute of the alarm. The role is
        // valid for 40 seconds more at least.
        let minute_ms = in_a_later_minute(32) - 2_000;
        first.arm("alarm", minute_ms + 2_000).await;
        tokio::time::sleep(Duration::from_millis(minute_ms - 30_000 - now_ms())).await;
        first.kill().await;

        let second = Node::start(root.path(), "second", &env).await;
        assert_on_time("alarm", second.late("alarm", 120).await);
    });
}

/// Nobody tells the other node of a pair that its peer was killed. It knew so at
/// its next scan, up to a minute later.
#[test]
fn an_alarm_of_a_killed_node_rings_on_its_peer_when_the_lease_has_ended() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        // As in production: no balancing, so the leases are sampled for the
        // format of the bucket alone.
        let env = [("CELLD_REBALANCE_INTERVAL_MS", "0")];
        // A node scans when the leases it saw at its start can have ended, and
        // before each minute, and cleans up a minute after its start. Started in
        // the second half of a minute, it does none of it from the kill, one
        // second into the next one, to the alarm.
        let sleep_until = async |at_ms: u64| {
            tokio::time::sleep(Duration::from_millis(at_ms.saturating_sub(now_ms()))).await;
        };
        let minute_ms = (now_ms() + 30_000).next_multiple_of(60_000);
        sleep_until(minute_ms - 28_000).await;
        let first = Node::start(root.path(), "first", &env).await;
        let second = Node::start(root.path(), "second", &env).await;
        assert!(now_ms() < minute_ms - 15_000, "the machine is too slow");
        sleep_until(minute_ms + 1_000).await;
        let at_ms = now_ms() + 25_000;
        first.arm("alarm", at_ms).await;
        first.kill().await;
        assert_on_time("alarm", second.late("alarm", 90).await);

        tokio::time::sleep(Duration::from_secs(12)).await;
        let log = second.log.lock().unwrap();
        let scans = log.matches("wake_scan_for_dead_peers").count();
        assert_eq!(scans, 1, "{log}");
    });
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
