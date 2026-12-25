// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A cron whose handler is cut runs again for the same `scheduledTime`. The
//! schedule of a script is one cell, and a cut says nothing to it: the budget
//! of the handler ends, or the node dies.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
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
  "durable_objects":{"bindings":[
    {"name":"LOG","class_name":"Log"}, {"name":"JOB","class_name":"Job"}
  ]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Log", "Job"]}],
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

// A cron and the alarm of an object do the same, each at its time.
async function run(env, time) {
  const lines = await log(env).note("start " + time);
  if (lines.filter((line) => line.startsWith("start")).length <= LONG_RUNS) {
    // Work that is never quiet: something ends in each millisecond.
    const busy = setInterval(() => {}, 1);
    await new Promise((resolve) => setTimeout(resolve, LONG_MS));
    clearInterval(busy);
  }
  await log(env).note("end " + time);
}

export class Job extends DurableObject {
  async arm(wait) {
    const time = Date.now() + wait;
    await this.ctx.storage.put("time", time);
    await this.ctx.storage.setAlarm(time);
  }
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    return new Response(null, { status: 101, webSocket: client });
  }
  // Each deployment here has another duration, so it names the version.
  version() {
    return LONG_MS;
  }
  async alarm() {
    await run(this.env, await this.ctx.storage.get("time"));
  }
}

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/hold") await log(env).hold(15_000);
    if (new URL(request.url).pathname === "/socket") return env.JOB.getByName("job").fetch(request);
    if (new URL(request.url).pathname === "/version")
      return new Response(String(await env.JOB.getByName("job").version()));
    if (new URL(request.url).pathname === "/arm") {
      const wait = Number(new URL(request.url).searchParams.get("wait") ?? 500);
      await env.JOB.getByName("job").arm(wait);
    }
    return new Response((await log(env).note()).join());
  },
  async scheduled(controller, env) {
    console.log("the schedule runs");
    await run(env, controller.scheduledTime);
  },
};
"#;

async fn deploy(root: &Path) {
    deploy_with(root, CONFIG, 1, LONG_MS).await;
}

fn build(root: &Path, config: &str, long_runs: usize, long_ms: u64) -> deploy::Built {
    std::fs::write(root.join("wrangler.json"), config).unwrap();
    let worker = WORKER
        .replace("LONG_RUNS", &long_runs.to_string())
        .replace("LONG_MS", &long_ms.to_string());
    std::fs::write(root.join("index.js"), worker).unwrap();
    deploy::build(&deploy::Options {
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
    .unwrap()
}

async fn deploy_with(root: &Path, config: &str, long_runs: usize, long_ms: u64) {
    let built = build(root, config, long_runs, long_ms);
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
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

/// The occurrences of one expression that come during a long run of the other one
/// run after it. They were lost, and nothing said so.
#[test]
fn a_cron_waits_for_a_long_run_of_another() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let config = CONFIG.replace(r#""* * * * *""#, r#""*/2 * * * *", "1-59/2 * * * *""#);
        deploy_with(root.path(), &config, 1, 65_000).await;
        let node = Node::start(root.path(), "node", &[]).await;

        let first = time(&node.lines(1, 90).await[0]);
        let lines = node.lines(5, 150).await;
        let runs: Vec<_> = (lines.iter())
            .map(|line| {
                (
                    line.split(' ').next().unwrap(),
                    (time(line) - first) / 1_000,
                )
            })
            .collect();
        let wanted = [
            ("start", 0),
            ("end", 0),
            ("start", 60),
            ("end", 60),
            ("start", 120),
        ];
        assert_eq!(runs[..5], wanted);
    });
}

/// What starts the handler in the tests of a stop: the schedule, or the alarm
/// of an object.
#[derive(Clone, Copy)]
enum Work {
    Cron,
    Alarm,
}

/// Two nodes, of which the first runs a handler of `long_ms`. It gets a stop
/// two seconds after the start of the handler. Returns the time that the stop
/// took, the time that the handler reports, the second node, and the directory.
async fn stop_inside(
    work: Work,
    long_ms: u64,
    total_ms: &str,
) -> (Duration, u64, Node, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
    let without = CONFIG.replace(r#""* * * * *""#, "");
    let config = match work {
        Work::Cron => CONFIG,
        Work::Alarm => &without,
    };
    deploy_with(root.path(), config, 1, long_ms).await;
    let env = [
        ("CELLD_TTL_MS", "8000"),
        ("CELLD_WAKER_TICK_MS", "1000"),
        ("CELLD_SHUTDOWN_TOTAL_MS", total_ms),
    ];
    if matches!(work, Work::Cron) {
        // The cron rings with the minute. If it rang while the second node starts, the
        // stop would come late in the handler, or after it.
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let second = now.as_secs() % 60;
        if second > 25 {
            tokio::time::sleep(Duration::from_secs(60 - second)).await;
        }
    }
    let first = Node::start(root.path(), "first", &env).await;
    let second = match work {
        // The first node to arm the schedule keeps it.
        Work::Cron => {
            let started = Instant::now();
            while first.log.lock().unwrap().matches(".cron:").count() == 0 {
                assert!(started.elapsed() < Duration::from_secs(20));
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Node::start(root.path(), "second", &env).await
        }
        Work::Alarm => {
            // First the node, whose start can take longer than the handler on a busy
            // machine. The stop would then find nothing to wait for.
            let second = Node::start(root.path(), "second", &env).await;
            assert_eq!(first.get("/arm").await.unwrap().0, 200);
            second
        }
    };
    let at = time(&second.lines(1, 90).await[0]);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let log = first.log.clone();
    let stopped = Instant::now();
    first.stop().await;
    let took = stopped.elapsed();
    assert!(
        !log.lock().unwrap().contains("shutdown_handoff"),
        "{}",
        log.lock().unwrap()
    );
    (took, at, second, root)
}

/// The runs of the handler for the time `at`.
fn runs(lines: &[String], at: u64) -> Vec<&str> {
    let of = lines.iter().filter(|line| time(line) == at);
    of.map(|line| line.split_once(' ').unwrap().0).collect()
}

async fn a_stop_lets_it_finish(work: Work) {
    // A window of 25 seconds, the default.
    let (took, at, second, _root) = stop_inside(work, 10_000, "40000").await;
    assert!(took > Duration::from_secs(5), "{took:?}");
    assert!(took < Duration::from_secs(12), "{took:?}");
    assert_eq!(runs(&second.lines(2, 5).await, at), ["start", "end"]);
    // The successor would have repeated it by now.
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(runs(&second.lines(2, 5).await, at), ["start", "end"]);
    if matches!(work, Work::Cron) {
        // The next occurrence is the successor's.
        let lines = second.lines(4, 75).await;
        assert_eq!(time(&lines[2]), at + 60_000, "{lines:?}");
    }
}

#[test]
fn a_stop_lets_a_cron_finish() {
    run(a_stop_lets_it_finish(Work::Cron));
}

#[test]
fn a_stop_lets_the_alarm_of_an_object_finish() {
    run(a_stop_lets_it_finish(Work::Alarm));
}

/// Past the window the stop cuts the handler, however busy it is, and the
/// successor repeats it.
async fn a_stop_cuts_it(work: Work) {
    // A window of 5 seconds.
    let (took, at, second, _root) = stop_inside(work, 100_000, "8000").await;
    assert!(took > Duration::from_secs(4), "{took:?}");
    assert!(took < Duration::from_secs(8), "{took:?}");
    let lines = second.lines(3, 45).await;
    assert_eq!(runs(&lines[..3], at), ["start", "start", "end"]);
}

#[test]
fn a_stop_cuts_a_cron_that_takes_too_long() {
    run(a_stop_cuts_it(Work::Cron));
}

#[test]
fn a_stop_cuts_the_alarm_of_an_object_that_takes_too_long() {
    run(a_stop_cuts_it(Work::Alarm));
}

/// A new schedule waits for the run that goes on, and then applies.
#[test]
fn a_deployment_lets_a_cron_finish() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 1, 10_000).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        let first = time(&node.lines(1, 90).await[0]);
        let other = CONFIG.replace("* * * * *", "*/2 * * * *");
        deploy_with(root.path(), &other, 0, 0).await;

        let lines = node.lines(3, 150).await;
        assert_eq!(runs(&lines, first), ["start", "end"], "{lines:?}");
        let next = time(&lines[2]);
        assert!(next > first && next.is_multiple_of(120_000), "{lines:?}");
    });
}

/// The only other node takes the offer of a cell and never answers. The node that
/// stops must not wait for it until its deadline: the record is released by then,
/// so the next node serves the cell, and the alarm in it still rings.
#[test]
fn a_stop_does_not_wait_for_a_successor_that_never_answers() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), &CONFIG.replace(r#""* * * * *""#, ""), 0, 0).await;
        let env = [
            ("CELLD_WAKER_TICK_MS", "1000"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
        ];
        let first = Node::start(root.path(), "first", &env).await;
        assert_eq!(first.get("/arm?wait=30000").await.unwrap().0, 200);
        assert_eq!(first.get("/").await.unwrap().0, 200);

        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = mute.local_addr().unwrap().to_string();
        let offers = tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(mute.accept().await.unwrap());
            }
        });
        let bucket = celld::dev::open_local_bucket(&root.path().join("objects.sqlite3")).unwrap();
        let (lease, _) = bucket.get("nodes/first.json").await.unwrap().unwrap();
        let mut lease: serde_json::Value = serde_json::from_slice(&lease).unwrap();
        lease["node"] = "mute".into();
        lease["addr"] = address.into();
        lease["expires_ms"] = (lease["expires_ms"].as_u64().unwrap() + 600_000).into();
        lease.as_object_mut().unwrap().remove("log");
        let lease = serde_json::to_vec(&lease).unwrap();
        bucket.put("nodes/mute.json", lease).await.unwrap();

        let log = first.log.clone();
        let stopped = Instant::now();
        first.stop().await;
        let took = stopped.elapsed();
        let log = log.lock().unwrap().clone();
        assert!(log.contains("cell_handoff_unanswered"), "{took:?}\n{log}");
        assert!(!log.contains("shutdown_handoff_stalled"), "{took:?}\n{log}");
        assert!(took < Duration::from_secs(15), "{took:?}\n{log}");

        offers.abort();
        bucket.delete("nodes/mute.json").await.unwrap();
        let second = Node::start(root.path(), "second", &env).await;
        // Nobody asks for the object. Its alarm wakes it.
        let lines = second.lines(2, 60).await;
        let at = time(&lines[0]);
        assert_eq!(runs(&lines, at), ["start", "end"], "{lines:?}");
    });
}

/// A deployment waits for the WebSocket of an object, and a request waits for
/// the deployment. The node that stops then must wait for neither.
#[test]
fn a_stop_during_a_deployment_does_not_wait_for_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let config = CONFIG.replace(r#""* * * * *""#, "");
        deploy_with(root.path(), &config, 0, 1).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let first = Node::start(root.path(), "first", &env).await;
        let second = Node::start(root.path(), "second", &env).await;
        assert_eq!(first.get("/version").await.unwrap(), (200, "1".into()));
        let mut socket = tokio::net::TcpStream::connect(&first.address)
            .await
            .unwrap();
        let upgrade = "GET /socket HTTP/1.1\r\nhost: a\r\nconnection: upgrade\r\n\
             upgrade: websocket\r\nsec-websocket-version: 13\r\n\
             sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
        socket.write_all(upgrade.as_bytes()).await.unwrap();
        let mut reply = [0; 12];
        socket.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"HTTP/1.1 101");

        deploy_with(root.path(), &config, 0, 2).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        let log = first.log.clone();
        let url = format!("http://{}/version", first.address);
        let waiting = tokio::spawn(first.client.get(url).send());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waiting.is_finished(), "the object did not wait");

        let stopped = Instant::now();
        first.stop().await;
        let took = stopped.elapsed();
        let log = log.lock().unwrap().clone();
        assert!(!log.contains("shutdown_handoff"), "{took:?}\n{log}");
        assert!(took < Duration::from_secs(8), "{took:?}\n{log}");
        let answer = waiting.await.unwrap().unwrap();
        assert_eq!(answer.status(), 200);
        assert_eq!(answer.text().await.unwrap(), "1");
        // The successor need not wait for the lease of the node.
        let asked = Instant::now();
        assert_eq!(second.get("/version").await.unwrap(), (200, "2".into()));
        assert!(asked.elapsed() < Duration::from_secs(4));
    });
}

/// A node cannot read a new version at first, as when S3 fails for a moment. It
/// stays on the old one and takes the new one when it can.
#[test]
fn a_node_tries_again_to_load_a_deployment() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let config = CONFIG.replace(r#""* * * * *""#, "");
        deploy_with(root.path(), &config, 0, 1).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        assert_eq!(node.get("/version").await.unwrap(), (200, "1".into()));

        let bucket = celld::dev::open_local_bucket(&root.path().join("objects.sqlite3")).unwrap();
        let built = build(root.path(), &config, 0, 2);
        deploy::write_staged(&bucket, &built).await.unwrap();
        let module = format!("{}/index.js", built.prefix);
        let (body, _) = bucket.get(&module).await.unwrap().unwrap();
        bucket.delete(&module).await.unwrap();
        let version = deploy::VersionRef {
            script: built.script_name.clone(),
            version: built.version.clone(),
        };
        deploy::activate(&bucket, &[version], None).await.unwrap();
        let started = Instant::now();
        while !node
            .log
            .lock()
            .unwrap()
            .contains("deployment_adoption_failed")
        {
            assert!(started.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(node.get("/version").await.unwrap(), (200, "1".into()));

        bucket.put(&module, body.to_vec()).await.unwrap();
        let started = Instant::now();
        while node.get("/version").await.unwrap().1 != "2" {
            let log = node.log.lock().unwrap().clone();
            assert!(started.elapsed() < Duration::from_secs(20), "{log}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
}

/// An object answers on the old version while its alarm runs, and moves when the
/// handler has ended.
#[test]
fn a_deployment_lets_an_object_answer_while_its_alarm_runs() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let config = CONFIG.replace(r#""* * * * *""#, "");
        deploy_with(root.path(), &config, 1, 12_000).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        assert_eq!(node.get("/arm").await.unwrap().0, 200);
        let at = time(&node.lines(1, 10).await[0]);
        deploy_with(root.path(), &config, 0, 0).await;

        let started = Instant::now();
        let mut answers = Vec::new();
        while answers.last().is_none_or(|version| version != "0") {
            assert!(started.elapsed() < Duration::from_secs(40), "{answers:?}");
            let asked = Instant::now();
            let (status, version) = node.get("/version").await.unwrap();
            assert_eq!(status, 200, "{version}");
            // The time to load the new version, and not that of the handler.
            assert!(asked.elapsed() < Duration::from_secs(4), "{answers:?}");
            answers.push(version);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(answers.len() > 10 && answers[0] == "12000", "{answers:?}");
        assert!(started.elapsed() > Duration::from_secs(9), "{answers:?}");
        assert_eq!(runs(&node.lines(2, 5).await, at), ["start", "end"]);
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

/// The schedule is all that changes, and the node that runs takes it.
#[test]
fn a_deployment_of_only_a_new_cron_reaches_a_running_node() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let yearly = CONFIG.replace("* * * * *", "0 0 1 1 *");
        deploy_with(root.path(), &yearly, 0, 0).await;
        let env = [("CELLD_DEPLOY_POLL_S", "1")];
        let node = Node::start(root.path(), "node", &env).await;
        assert_eq!(node.get("/").await.unwrap(), (200, String::new()));

        deploy_with(root.path(), CONFIG, 0, 0).await;
        node.lines(2, 90).await;
    });
}

/// A run that outlives the maximum age is cut, and a new schedule does not
/// repeat it when it has dropped its expression.
#[test]
fn a_deployment_with_another_cron_does_not_repeat_the_old_one() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy_with(root.path(), CONFIG, 1, 100_000).await;
        let env = [
            ("CELLD_DEPLOY_POLL_S", "1"),
            ("CELLD_DEPLOY_MAX_AGE_S", "3"),
        ];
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
