// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A cron whose handler is cut runs again for the same `scheduledTime`. The
//! schedule of a script is one cell, and a cut says nothing to it: the budget
//! of the handler ends, or the node dies.

use std::path::Path;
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
  "name":"cron", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"LOG","class_name":"Log"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Log"]}],
  "triggers":{"crons":["* * * * *"]}
}"#;

/// The first `LONG_RUNS` runs take `LONG_MS`, every other one no time.
const LONG_MS: u64 = 20_000;
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Log extends DurableObject {
  hold(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
  note(line) {
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS log (line TEXT)");
    if (line) this.ctx.storage.sql.exec("INSERT INTO log VALUES (?)", line);
    return this.ctx.storage.sql.exec("SELECT line FROM log ORDER BY rowid").toArray().map((row) => row.line);
  }
}

const log = (env) => env.LOG.get(env.LOG.idFromName("log"));

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/hold") await log(env).hold(15_000);
    return new Response((await log(env).note()).join());
  },
  async scheduled(controller, env) {
    console.log("the schedule runs");
    const lines = await log(env).note("start " + controller.scheduledTime);
    if (lines.filter((line) => line.startsWith("start")).length <= LONG_RUNS) {
      // Work that is never quiet: something ends in each millisecond.
      const busy = setInterval(() => {}, 1);
      await new Promise((resolve) => setTimeout(resolve, LONG_MS));
      clearInterval(busy);
    }
    await log(env).note("end " + controller.scheduledTime);
  },
};
"#;

async fn deploy(root: &Path) {
    deploy_with(root, CONFIG, 1, LONG_MS).await;
}

async fn deploy_with(root: &Path, config: &str, long_runs: usize, long_ms: u64) {
    std::fs::write(root.join("wrangler.json"), config).unwrap();
    let worker = WORKER
        .replace("LONG_RUNS", &long_runs.to_string())
        .replace("LONG_MS", &long_ms.to_string());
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

    /// Kill the node, as an out-of-memory kill does.
    async fn kill(mut self) {
        self.child.kill().await.unwrap();
    }

    /// Stop the node as a rolling restart does.
    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }

    /// The lines of the log once there are `count`.
    async fn lines(&self, count: usize, seconds: u64) -> Vec<String> {
        let started = Instant::now();
        loop {
            let reply = self.get("/").await;
            if let Ok((200, body)) = &reply {
                let lines: Vec<String> = body.split(',').map(Into::into).collect();
                if !body.is_empty() && lines.len() >= count {
                    return lines;
                }
            }
            assert!(
                started.elapsed() < Duration::from_secs(seconds),
                "{reply:?}, not {count} lines\n{}",
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(300), test).await })
        .expect("the cron test timed out");
}

/// The time of a line: `start 1797987960000`.
fn time(line: &str) -> u64 {
    line.split_once(' ').unwrap().1.parse().unwrap()
}

#[test]
fn a_cron_that_its_budget_cuts_runs_again_for_the_same_time() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let env = [("CELLD_HANDLER_BUDGET_S", "4")];
        let node = Node::start(root.path(), "node", &env).await;

        let first = time(&node.lines(1, 90).await[0]);
        assert_eq!(first % 60_000, 0);
        let lines = node.lines(3, 30).await;
        assert_eq!(
            lines[..3],
            [
                format!("start {first}"),
                format!("start {first}"),
                format!("end {first}")
            ]
        );
    });
}

/// Every node asks the cell to arm its schedule once it has loaded the
/// deployment. That must not take the deadline of a run that goes on, or
/// nobody repeats the run when its node dies.
#[test]
fn a_cron_survives_its_node_after_another_node_has_loaded_the_schedule() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        // A node finds what another one owed by a scan.
        let env = [("CELLD_TTL_MS", "8000"), ("CELLD_WAKER_TICK_MS", "1000")];
        let first = Node::start(root.path(), "first", &env).await;
        let at = time(&first.lines(1, 90).await[0]);

        let second = Node::start(root.path(), "second", &env).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        first.kill().await;

        let lines = second.lines(3, 45).await;
        assert_eq!(
            lines[..3],
            [
                format!("start {at}"),
                format!("start {at}"),
                format!("end {at}")
            ]
        );
    });
}

/// The operation deadline cannot stop a handler, so it must not start a second
/// one beside it.
#[test]
fn a_cron_longer_than_the_operation_deadline_runs_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 1, 8_000).await;
        // Not shorter: the deadline bounds the proof of each write as well.
        let env = [("CELLD_OPERATION_DEADLINE_MS", "2000")];
        let node = Node::start(root.path(), "node", &env).await;

        let first = time(&node.lines(1, 90).await[0]);
        let lines = node.lines(2, 30).await;
        assert_eq!(lines, [format!("start {first}"), format!("end {first}")]);
        // A copy that started beside it would end by now.
        tokio::time::sleep(Duration::from_secs(9)).await;
        let lines = node.lines(2, 5).await;
        let of_first = lines.iter().filter(|line| time(line) == first).count();
        assert_eq!(of_first, 2, "{lines:?}");
    });
}

/// The handler budget ends every run of one occurrence. The third cut gives it
/// up, and the schedule goes on.
#[test]
fn a_cron_that_is_cut_three_times_gives_way_to_the_next_occurrence() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 3, LONG_MS).await;
        let env = [("CELLD_HANDLER_BUDGET_S", "3")];
        let node = Node::start(root.path(), "node", &env).await;

        let first = time(&node.lines(1, 90).await[0]);
        let lines = node.lines(5, 90).await;
        let next = time(&lines[3]);
        assert!(next > first && next.is_multiple_of(60_000), "{lines:?}");
        assert_eq!(
            lines[..5],
            [
                format!("start {first}"),
                format!("start {first}"),
                format!("start {first}"),
                format!("start {next}"),
                format!("end {next}"),
            ]
        );
    });
}

/// A stop cancels the run and hands the schedule over, however busy the handler
/// is. The successor repeats the run.
#[test]
fn a_node_that_stops_inside_a_cron_does_not_wait_for_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 1, 100_000).await;
        let env = [("CELLD_TTL_MS", "8000"), ("CELLD_WAKER_TICK_MS", "1000")];
        let first = Node::start(root.path(), "first", &env).await;
        let at = time(&first.lines(1, 90).await[0]);
        let second = Node::start(root.path(), "second", &env).await;

        let stopped = Instant::now();
        let log = first.log.clone();
        first.stop().await;
        assert!(
            stopped.elapsed() < Duration::from_secs(8),
            "the stop took {:?}\n{}",
            stopped.elapsed(),
            log.lock().unwrap()
        );
        let lines = second.lines(3, 45).await;
        assert_eq!(
            lines[..3],
            [
                format!("start {at}"),
                format!("start {at}"),
                format!("end {at}")
            ]
        );
    });
}

/// A deployment without the schedule ends it, also for a run that goes on.
#[test]
fn a_deployment_without_crons_ends_the_schedule() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 1, 10_000).await;
        let env = [
            ("CELLD_DEPLOY_POLL_S", "1"),
            ("CELLD_WAKER_TICK_MS", "1000"),
        ];
        let node = Node::start(root.path(), "node", &env).await;
        let first = time(&node.lines(1, 90).await[0]);
        let without = CONFIG.replace(r#""* * * * *""#, "");
        deploy_with(root.path(), &without, 0, 0).await;

        // Past the next occurrence, and the one after it.
        tokio::time::sleep(Duration::from_secs(125)).await;
        let lines = node.lines(1, 5).await;
        assert!(lines.iter().all(|line| time(line) == first), "{lines:?}");
        let log = node.log.lock().unwrap().clone();
        assert!(!log.contains("runtime start failed"), "{log}");
    });
}

/// A new schedule does not repeat a run of an expression that it dropped.
#[test]
fn a_deployment_with_another_cron_does_not_repeat_the_old_one() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 1, 100_000).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        let first = time(&node.lines(1, 90).await[0]);
        let other = CONFIG.replace("* * * * *", "*/2 * * * *");
        deploy_with(root.path(), &other, 0, 0).await;

        let lines = node.lines(3, 150).await;
        let next = time(&lines[1]);
        assert!(next > first && next.is_multiple_of(120_000), "{lines:?}");
        assert_eq!(
            lines[..3],
            [
                format!("start {first}"),
                format!("start {next}"),
                format!("end {next}")
            ]
        );
    });
}

/// The schedule belongs to the script. Its cell under the old name must not
/// run the handler beside the new one.
#[test]
fn a_renamed_script_runs_a_cron_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 0, 0).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        node.lines(2, 90).await;
        let renamed = CONFIG.replace(r#""name":"cron""#, r#""name":"other""#);
        deploy_with(root.path(), &renamed, 0, 0).await;

        // The object of the new script has a log of its own.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let lines = node.lines(2, 90).await;
        let at = time(&lines[0]);
        tokio::time::sleep(Duration::from_secs(3)).await;
        let lines = node.lines(2, 5).await;
        let runs = lines.iter().filter(|line| time(line) == at).count();
        assert_eq!(runs, 2, "{lines:?}");
    });
}

/// Nothing else arms a schedule that is new, so a node that cannot reach the
/// cell at first has to go on.
#[test]
fn a_new_schedule_is_armed_however_long_the_node_is_full() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let without = CONFIG.replace(r#""* * * * *""#, "");
        deploy_with(root.path(), &without, 0, 0).await;
        let env = [
            ("CELLD_DEPLOY_POLL_S", "1"),
            ("CELLD_MAX_RESIDENT_CELLS", "1"),
            ("CELLD_OPERATION_DEADLINE_MS", "500"),
        ];
        let node = Node::start(root.path(), "node", &env).await;
        let full = async {
            assert_eq!(node.get("/hold").await.unwrap().0, 200);
        };
        let deployed = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            deploy(root.path()).await;
        };
        tokio::join!(full, deployed);
        let started = Instant::now();
        while !node.log.lock().unwrap().contains("the schedule runs") {
            assert!(
                started.elapsed() < Duration::from_secs(100),
                "{}",
                node.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
}
