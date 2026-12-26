// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! What starts without a request (alarms, crons, Workflows, queues) while the
//! objects leave memory after seconds without use.
//!
//! `CELLD_ALARM_RESIDENT_MS` decides whether an object with a near alarm leaves
//! at all, so each scenario runs with its default, where it stays, and with a
//! small value, where it leaves between two rings. Each checks which of the two
//! it saw: a start of an object in memory is one line in the log of its node.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

#[path = "support/counting_s3.rs"]
mod counting_s3;
use counting_s3::Bucket;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const CONFIG: &str = r#"{
  "name":"sleepers", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"BELL","class_name":"Bell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Bell"]}],
  "triggers":{"crons":[CRONS]},
  "queues":{
    "producers":[
      {"binding":"QUICK","queue":"quick"}, {"binding":"SLOW","queue":"slow"},
      {"binding":"AGAIN","queue":"again"}, {"binding":"BATCH","queue":"batch"}
    ],
    "consumers":[
      {"queue":"quick","max_batch_timeout":0}, {"queue":"slow","max_batch_timeout":0},
      {"queue":"again","max_batch_timeout":0}, {"queue":"batch","max_batch_timeout":5}
    ]
  },
  "workflows":[{"binding":"FLOW","name":"flow","class_name":"Flow"}]
}"#;

/// Whatever happens is a line `note WHAT WHO DUE NOW EXTRA`.
const WORKER: &str = r#"
import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";

const note = (what, who, due, extra = 0) =>
  console.log(`note ${what} ${who} ${Math.round(due)} ${Date.now()} ${extra}`);
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Bell extends DurableObject {
  async arm(plan) {
    await this.ctx.storage.put("plan", plan);
    await this.ctx.storage.setAlarm(plan.at);
  }
  async leave(plan) {
    this.leaves(plan, 0);
  }
  leaves(plan, value) {
    const work = async (wait) => {
      await wait;
      await this.ctx.storage.put("left", value);
      note("left", plan.who, 0);
    };
    if (plan.how === "timer") setTimeout(() => work(), plan.left);
    else if (plan.how === "call") work(this.env.BELL.getByName("other").hold(plan.left));
    else this.ctx.waitUntil(work(pause(plan.left)));
  }
  async hold(ms) {
    await pause(ms);
  }
  async left() {
    return await this.ctx.storage.get("left");
  }
  async rings() {
    return (await this.ctx.storage.get("rings")) ?? 0;
  }
  async alarm(info) {
    const plan = await this.ctx.storage.get("plan");
    const rings = await this.rings() + 1;
    await this.ctx.storage.put("rings", rings);
    note("ring", plan.who, info.scheduledTime, info.retryCount);
    if (plan.fails > info.retryCount) throw new Error("told to fail");
    if (plan.run) await pause(plan.run);
    if (plan.left) this.leaves(plan, rings);
    if (rings < plan.times) await this.ctx.storage.setAlarm(plan.at + rings * plan.every);
    note("end", plan.who, info.scheduledTime);
  }
}

const tries = {};

export class Flow extends WorkflowEntrypoint {
  async run(event, step) {
    const { who, mode, ms } = event.payload;
    if (mode === "sleep") {
      const due = await step.do("before", async () => { note("before", who, 0); return Date.now() + ms; });
      await step.sleep("nap", ms);
      await step.do("after", async () => note("after", who, due));
    } else if (mode === "long") {
      await step.do("work", async () => { note("start", who, 0); await pause(ms); note("worked", who, 0); });
      await step.sleep("nap", 3000);
      await step.do("after", async () => note("after", who, 0));
    } else if (mode === "event") {
      const got = await step.waitForEvent("wait", { type: "go", timeout: "10 minutes" });
      await step.do("after", async () => note("after", who, got.payload));
    } else if (mode === "timeout") {
      const due = await step.do("before", async () => Date.now() + ms);
      try { await step.waitForEvent("wait", { type: "go", timeout: ms }); }
      catch { await step.do("after", async () => note("after", who, due)); }
    } else if (mode === "retry") {
      const retries = { limit: 5, delay: ms, backoff: "constant" };
      await step.do("work", { retries }, async ({ attempt }) => {
        note("try", who, 0, attempt);
        if (attempt < 3) throw new Error("told to fail");
      });
      await step.do("after", async () => note("after", who, 0));
    } else if (mode === "over") {
      // The first try alone takes too long, in the memory of one isolate.
      await step.do("work", async () => {
        note("start", who, 0);
        const first = !tries[who];
        tries[who] = true;
        if (first) await pause(ms);
      });
      await step.do("after", async () => note("after", who, 0));
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const ask = url.searchParams.has("q") ? JSON.parse(url.searchParams.get("q")) : {};
    if (url.pathname === "/arm") await env.BELL.getByName(ask.who).arm(ask);
    else if (url.pathname === "/leave") await env.BELL.getByName(ask.who).leave(ask);
    else if (url.pathname === "/rings") return new Response(String(await env.BELL.getByName(ask.who).rings()));
    else if (url.pathname === "/left") return new Response(String(await env.BELL.getByName(ask.who).left()));
    else if (url.pathname === "/flow") await env.FLOW.create({ id: ask.who, params: ask });
    else if (url.pathname === "/event") {
      await (await env.FLOW.get(ask.who)).sendEvent({ type: "go", payload: Date.now() });
    } else if (url.pathname === "/status") {
      return Response.json(await (await env.FLOW.get(ask.who)).status());
    } else if (url.pathname === "/send") {
      const due = Date.now() + (ask.delaySeconds ?? 0) * 1000;
      await env[ask.queue].send({ ...ask, due }, { delaySeconds: ask.delaySeconds ?? 0 });
    }
    return new Response("done");
  },
  async queue(batch) {
    for (const message of batch.messages) {
      const { who, due, run, fails, again } = message.body;
      note("got", who, due, message.attempts);
      if (run) await pause(run);
      if (message.attempts <= (fails ?? 0)) message.retry({ delaySeconds: again });
    }
  },
  async scheduled(controller) {
    const who = controller.cron.replaceAll(" ", "_");
    note("cron", who, controller.scheduledTime);
    if (controller.cron === "*/1 * * * *") {
      // It fails when the next occurrence is late already.
      await pause(Math.max(0, controller.scheduledTime + 61_000 - Date.now()));
      throw new Error("always");
    }
    await pause(CRON_MS);
    note("cron-end", who, controller.scheduledTime);
  },
};
"#;

/// Objects leave memory after this many seconds without use.
const IDLE_S: &str = "2";

/// The two residency windows of an object with a near alarm.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Near {
    /// An alarm within the hour, the default, keeps it in memory.
    Stays,
    /// Only the last second before an alarm does.
    Leaves,
}

#[derive(Clone, Debug)]
struct Note {
    what: String,
    who: String,
    due: i64,
    now: i64,
    extra: i64,
}

impl Note {
    fn late(&self) -> i64 {
        self.now - self.due
    }
}

struct Fleet {
    root: tempfile::TempDir,
    bucket: Bucket,
    near: Near,
    /// The output of all its nodes.
    log: Arc<Mutex<String>>,
}

struct Node {
    child: Child,
    address: String,
    client: reqwest::Client,
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, logs: [Arc<Mutex<String>>; 2]) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            for log in &logs {
                let mut log = log.lock().unwrap();
                log.push_str(&line);
                log.push('\n');
            }
        }
    });
}

/// Write a deployment to a local store, and return its file.
async fn build(root: &Path, config: &str, cron_ms: u64) -> PathBuf {
    std::fs::write(root.join("wrangler.json"), config).unwrap();
    let worker = WORKER.replace("CRON_MS", &cron_ms.to_string());
    std::fs::write(root.join("index.js"), worker).unwrap();
    let database = root.join("objects.sqlite3");
    let local = celld::dev::open_local_bucket(&database).unwrap();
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
    celld::wake_format::ensure_ready(&local).await.unwrap();
    deploy::write(&local, &built).await.unwrap();
    database
}

impl Fleet {
    async fn new(near: Near) -> Self {
        Self::with_crons(near, "", 0).await
    }

    async fn with_crons(near: Near, crons: &str, cron_ms: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let database = build(path, &CONFIG.replace("CRONS", crons), cron_ms).await;
        Self {
            bucket: Bucket::serve(&database),
            root,
            near,
            log: Arc::default(),
        }
    }

    /// Put another version in the place of the one that runs.
    async fn deploy(&self, config: &str) {
        let database = build(self.root.path(), config, 0).await;
        self.bucket.load(&database);
    }

    /// Start a node with a name, a disk and an address of its own.
    async fn start(&self, name: &str, env: &[(&str, &str)]) -> Node {
        let path: &Path = self.root.path();
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command
            .current_dir(path)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_WATCH", path.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            // Pressure on the test machine must not close the ready gate.
            .env("CELLD_MAX_RSS_MB", "0")
            .env("CELLD_IDLE_EVICT_S", IDLE_S);
        if self.near == Near::Leaves {
            command.env("CELLD_ALARM_RESIDENT_MS", "1000");
        }
        let mut child = command
            .envs(self.bucket.env())
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let own = Arc::new(Mutex::new(String::new()));
        capture(
            child.stdout.take().unwrap(),
            [own.clone(), self.log.clone()],
        );
        capture(
            child.stderr.take().unwrap(),
            [own.clone(), self.log.clone()],
        );
        let address = loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let log = own.lock().unwrap();
            let listening = (log.lines()).find_map(|line| line.strip_prefix("celld listening on "));
            if let Some(line) = listening {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap();
        let node = Node {
            child,
            address,
            client,
        };
        while node.get("/.well-known/celld/health").await.0 != 200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    fn notes(&self, what: &str, who: &str) -> Vec<Note> {
        let log = self.log.lock().unwrap();
        let notes = log.lines().filter_map(|line| {
            let mut words = line.split_once("note ")?.1.split_whitespace();
            let (what, who) = (words.next()?.to_owned(), words.next()?.to_owned());
            let mut number = || words.next()?.trim_matches('"').parse().ok();
            Some(Note {
                what,
                who,
                due: number()?,
                now: number()?,
                extra: number()?,
            })
        });
        notes
            .filter(|note| note.what == what && note.who == who)
            .collect()
    }

    /// Wait for this many notes, and a moment more for one too many.
    async fn expect(&self, what: &str, who: &str, count: usize, seconds: u64) -> Vec<Note> {
        let started = Instant::now();
        loop {
            let notes = self.notes(what, who);
            if notes.len() >= count {
                return notes;
            }
            assert!(
                started.elapsed() < Duration::from_secs(seconds),
                "{:?}: {} of {count} {what} {who}\n{}",
                self.near,
                notes.len(),
                self.about(who)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn about(&self, who: &str) -> String {
        let log = self.log();
        let lines = log
            .lines()
            .filter(|line| line.contains(who) || line.contains("WARN") || line.contains("ERROR"));
        lines.collect::<Vec<_>>().join("\n")
    }

    /// How often each object of a class came to memory.
    fn starts(&self, class: &str) -> BTreeMap<String, usize> {
        let mut starts = BTreeMap::new();
        for line in self.log.lock().unwrap().lines() {
            if !line.contains("cell_isolate_startup_timing") {
                continue;
            }
            let Some((_, scope)) = line.split_once("scope=") else {
                continue;
            };
            let scope = scope.split_whitespace().next().unwrap().trim_matches('"');
            if scope.starts_with(class) {
                *starts.entry(scope.to_owned()).or_default() += 1;
            }
        }
        starts
    }

    /// Without this a test shows nothing about a sleep.
    fn assert_slept(&self, class: &str, objects: usize, starts: usize) {
        let seen = self.starts(class);
        assert_eq!(seen.len(), objects, "{seen:?}");
        for (cell, seen) in &seen {
            match self.near {
                Near::Stays => assert_eq!(*seen, 1, "{cell} left memory"),
                Near::Leaves => assert!(*seen >= starts, "{cell} came to memory {seen} times"),
            }
        }
    }
}

impl Node {
    async fn get(&self, path: &str) -> (u16, String) {
        let url = format!("http://{}{path}", self.address);
        match self.client.get(url).send().await {
            Ok(response) => (
                response.status().as_u16(),
                response.text().await.unwrap_or_default(),
            ),
            Err(error) => (0, format!("{error:?}")),
        }
    }

    async fn ask(&self, path: &str, ask: serde_json::Value) -> String {
        let ask = percent_encoding::utf8_percent_encode(
            &ask.to_string(),
            percent_encoding::NON_ALPHANUMERIC,
        )
        .to_string();
        let (status, body) = self.get(&format!("{path}?q={ask}")).await;
        assert_eq!(status, 200, "{path}: {body}");
        body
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

fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    now.unwrap().as_millis() as i64
}

/// The start of the next minute that is this far away at least.
fn next_minute(least_ms: i64) -> i64 {
    ((now_ms() + least_ms) / 60_000 + 1) * 60_000
}

async fn seconds(seconds: u64) {
    tokio::time::sleep(Duration::from_secs(seconds)).await;
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(420), test).await })
        .expect("the test timed out");
}

const LATE_MS: i64 = 5_000;

/// Nothing starts early, and the start of the object is all that it may be late.
/// That takes milliseconds, and seconds while other builds have the machine: a
/// message was 2.2 seconds late there. Returns the worst.
fn assert_on_time(notes: &[Note]) -> i64 {
    for note in notes {
        assert!((0..LATE_MS).contains(&note.late()), "{note:?}");
    }
    notes.iter().map(Note::late).max().unwrap_or(0)
}

/// The figures of a run, for `--nocapture`.
macro_rules! say {
    ($($part:tt)*) => {
        eprintln!($($part)*)
    };
}

async fn alarms(near: Near) {
    let fleet = Fleet::new(near).await;
    let node = fleet.start("node", &[]).await;
    // One alarm each, around the idle time of two seconds and across the
    // samples of a second that end it: some come due while the object leaves.
    let mut once = Vec::new();
    for step in 0..60 {
        let who = format!("once{step}");
        let at = now_ms() + 1_000 + step * 100;
        node.ask("/arm", serde_json::json!({ "who": who, "at": at }))
            .await;
        once.push(who);
    }
    let far = ["far0", "far1", "far2", "far3", "far4"];
    let periodic = ["beat0", "beat1", "beat2", "beat3", "beat4"];
    let long = ["long0", "long1", "long2", "long3", "long4"];
    let failing = ["fail0", "fail1", "fail2", "fail3", "fail4"];
    let at = now_ms() + 5_000;
    for who in far {
        let ask = serde_json::json!({ "who": who, "at": at + 10_000 });
        node.ask("/arm", ask).await;
    }
    for who in periodic {
        let ask = serde_json::json!({ "who": who, "at": at, "every": 4_000, "times": 8 });
        node.ask("/arm", ask).await;
    }
    for who in long {
        let ask = serde_json::json!(
            { "who": who, "at": at, "every": 11_000, "times": 3, "run": 5_000 });
        node.ask("/arm", ask).await;
    }
    for who in failing {
        let ask = serde_json::json!({ "who": who, "at": at, "fails": 3 });
        node.ask("/arm", ask).await;
    }

    let mut worst = BTreeMap::new();
    for who in once.iter().map(String::as_str).chain(far) {
        let rings = fleet.expect("end", who, 1, 30).await;
        assert_eq!(rings.len(), 1, "{rings:?}");
    }
    for who in periodic {
        fleet.expect("end", who, 8, 60).await;
    }
    for who in long {
        fleet.expect("end", who, 3, 60).await;
    }
    for who in failing {
        fleet.expect("end", who, 1, 60).await;
    }
    // A second copy of any of them would come now.
    seconds(6).await;
    let groups = [
        (
            "once",
            once.iter().map(String::as_str).collect::<Vec<_>>(),
            1,
        ),
        ("far", far.to_vec(), 1),
        ("periodic", periodic.to_vec(), 8),
        ("long", long.to_vec(), 3),
        // Three failures, and a retry 2, 4 and 8 seconds after each.
        ("failing", failing.to_vec(), 4),
    ];
    for (group, names, rings) in groups {
        let mut all = Vec::new();
        for who in names {
            let notes = fleet.notes("ring", who);
            assert_eq!(notes.len(), rings, "{notes:?}");
            if group == "failing" {
                for (retry, pair) in notes.windows(2).enumerate() {
                    let waited = pair[1].due - pair[0].now;
                    let backoff = 2_000 << retry;
                    assert!(
                        (backoff - 1_000..backoff + 1_000).contains(&waited),
                        "{notes:?}"
                    );
                }
            }
            all.extend(notes);
        }
        worst.insert(group, assert_on_time(&all));
    }
    let starts = fleet.starts("Bell:");
    say!(
        "{near:?}: worst lateness {worst:?}, starts {}",
        starts.values().sum::<usize>()
    );
    // The object with the nearest alarms never sleeps.
    let slept = starts.values().filter(|starts| **starts > 1).count();
    match near {
        Near::Stays => assert_eq!(slept, 0, "{starts:?}"),
        Near::Leaves => assert!(slept >= 40, "{slept}: {starts:?}"),
    }
}

#[test]
fn alarms_ring_once_and_on_time_in_memory() {
    run(alarms(Near::Stays));
}

#[test]
fn alarms_ring_once_and_on_time_from_a_sleep() {
    run(alarms(Near::Leaves));
}

/// A promise in `waitUntil`, a timer or a call that a request or an alarm leaves goes
/// on after its handler, keeps its object in memory on Cloudflare, and must reach the
/// storage. Each object has its handler a second
/// later than the last one, so that some are cut whenever the object may leave.
/// Returns what became of each work.
async fn left_behind(near: Near, by_alarm: bool, idle_s: &str) -> Vec<bool> {
    const LEFT_MS: u64 = 5_000;
    let fleet = Fleet::new(near).await;
    let node = (fleet.start("node", &[("CELLD_IDLE_EVICT_S", idle_s)])).await;
    let names: Vec<_> = (0..12).map(|who| who.to_string()).collect();
    let at = now_ms() + 12_000;
    for (nth, who) in names.iter().enumerate() {
        let at = at + nth as i64 * 1_000;
        let how = ["waitUntil", "timer", "call"][nth % 3];
        let ask = serde_json::json!(
            { "who": who, "at": at, "left": LEFT_MS, "how": how });
        let path = if by_alarm { "/arm" } else { "/leave" };
        node.ask(path, ask).await;
    }
    let last = if by_alarm { at + 12_000 } else { now_ms() };
    let wait = last + LEFT_MS as i64 + 3_000 - now_ms();
    tokio::time::sleep(Duration::from_millis(wait as u64)).await;
    let mut kept = Vec::new();
    for who in names {
        let ask = serde_json::json!({ "who": who });
        kept.push(node.ask("/left", ask).await != "undefined");
    }
    let done = kept.iter().filter(|kept| **kept).count();
    say!("{near:?}, by alarm {by_alarm}, idle {idle_s} s: {done} of 12 done: {kept:?}");
    kept
}

#[test]
fn work_that_an_alarm_leaves_ends_where_nothing_sleeps() {
    run(async { assert_eq!(left_behind(Near::Stays, true, "600").await, [true; 12]) });
}

#[test]
fn work_that_a_request_leaves_is_not_cut_by_a_sleep() {
    run(async { assert_eq!(left_behind(Near::Stays, false, IDLE_S).await, [true; 12]) });
}

#[test]
fn work_that_an_alarm_leaves_is_not_cut_by_a_sleep() {
    run(async { assert_eq!(left_behind(Near::Stays, true, "10").await, [true; 12]) });
}

#[test]
fn work_that_an_alarm_leaves_is_not_cut_by_the_next_sleep() {
    run(async { assert_eq!(left_behind(Near::Leaves, true, "10").await, [true; 12]) });
}

/// An alarm is an event: the idle time begins anew after it, as after a request.
#[test]
fn the_idle_time_begins_after_an_alarm() {
    run(async {
        let fleet = Fleet::new(Near::Leaves).await;
        let node = (fleet.start("node", &[("CELLD_IDLE_EVICT_S", "10")])).await;
        let names = ["a", "b", "c", "d", "e"];
        let at = now_ms() + 16_000;
        for who in names {
            node.ask("/arm", serde_json::json!({ "who": who, "at": at }))
                .await;
        }
        for who in names {
            fleet.expect("end", who, 1, 30).await;
        }
        seconds(5).await;
        for who in names {
            node.ask("/rings", serde_json::json!({ "who": who })).await;
        }
        let starts = fleet.starts("Bell:");
        say!("five seconds after the alarm, starts {:?}", starts.values());
        // One to arm it and one for the alarm.
        assert!(starts.values().all(|starts| *starts == 2), "{starts:?}");
    });
}

/// An alarm in five minutes is no reason to stay.
#[test]
#[ignore = "differs from Cloudflare: by default an alarm within the hour keeps its object in memory (CELLD_ALARM_RESIDENT_MS)"]
fn a_near_alarm_does_not_keep_an_object_in_memory() {
    run(async {
        let fleet = Fleet::new(Near::Stays).await;
        let node = fleet.start("node", &[]).await;
        let names = ["a", "b", "c", "d", "e"];
        for who in names {
            let ask = serde_json::json!({ "who": who, "at": now_ms() + 300_000 });
            node.ask("/arm", ask).await;
        }
        seconds(8).await;
        for who in names {
            node.ask("/rings", serde_json::json!({ "who": who })).await;
        }
        let starts = fleet.starts("Bell:");
        assert!(starts.values().all(|starts| *starts == 2), "{starts:?}");
    });
}

/// The bucket is slow with the last proof of an object that leaves, so alarms
/// and requests come in the middle of that.
#[test]
fn alarms_and_requests_that_meet_a_slow_sleep_are_not_lost() {
    run(async {
        const OBJECTS: i64 = 40;
        const RINGS: usize = 8;
        let fleet = Fleet::new(Near::Leaves).await;
        let node = fleet.start("node", &[]).await;
        // The objects are armed one after another, and a busy machine has needed 30
        // seconds for that. So a first pass measures it, and no alarm is due before
        // the last one is set and the bucket is slow.
        let started = now_ms();
        for who in 0..OBJECTS {
            node.ask("/rings", serde_json::json!({ "who": who.to_string() }))
                .await;
        }
        let at = now_ms() + 5_000 + 2 * (now_ms() - started);
        for who in 0..OBJECTS {
            let ask = serde_json::json!({
                "who": who.to_string(), "at": at + who * 73, "every": 4_000 + who * 73, "times": RINGS });
            node.ask("/arm", ask).await;
        }
        (fleet.bucket).slow_down(|verb, key| match key.contains("/ltx/") && verb == "PUT" {
            true => Duration::from_millis(700),
            false => Duration::ZERO,
        });
        assert!(now_ms() < at, "the first alarm was due before all were set");
        // Half of the objects also have a client, at another time in each round.
        let mut asked = 0;
        while now_ms() < at + 58_000 {
            let asks = (0..OBJECTS / 2)
                .map(|who| node.ask("/rings", serde_json::json!({ "who": who.to_string() })));
            asked += futures_util::future::join_all(asks).await.len();
            tokio::time::sleep(Duration::from_millis(2_900)).await;
        }
        let mut all = Vec::new();
        for who in 0..OBJECTS {
            let rings = fleet.expect("ring", &who.to_string(), RINGS, 60).await;
            all.extend(rings);
        }
        seconds(4).await;
        for who in 0..OBJECTS {
            let rings = fleet.notes("ring", &who.to_string());
            assert_eq!(rings.len(), RINGS, "{rings:?}");
        }
        let mut late: Vec<_> = all.iter().map(Note::late).collect();
        late.sort();
        let starts = fleet.starts("Bell:");
        say!(
            "{asked} requests answered; late: median {}, worst {}; starts {:?}",
            late[late.len() / 2],
            late[late.len() - 1],
            starts.values()
        );
        assert!(late[0] >= 0 && late[late.len() - 1] < LATE_MS, "{late:?}");
        assert!(
            starts.values().filter(|starts| **starts > 3).count() >= 20,
            "{starts:?}"
        );
    });
}

async fn crons(near: Near, minutes: usize) {
    // Five fleets, each with its own schedule, for five times the runs.
    let every = r#""* * * * *", "*/2 * * * *", "1-59/2 * * * *""#;
    let one = async || {
        let fleet = Fleet::with_crons(near, every, 5_000).await;
        let _node = fleet.start("node", &[]).await;
        let started = now_ms();
        let first = next_minute(1_500);
        let until = first + (minutes as i64 - 1) * 60_000 + 25_000;
        tokio::time::sleep(Duration::from_millis((until - started) as u64)).await;
        // The schedule may have caught the minute before too, if the node was quick.
        let notes = |what, who| -> Vec<Note> {
            let notes = fleet.notes(what, who).into_iter();
            notes.filter(|note| note.due >= first).collect()
        };
        let all = notes("cron", "*_*_*_*_*");
        let halves = ["*/2_*_*_*_*", "1-59/2_*_*_*_*"].map(|who| notes("cron", who));
        let due = |notes: &[Note]| notes.iter().map(|note| note.due).collect::<Vec<_>>();
        let wanted: Vec<i64> = (0..minutes as i64).map(|n| first + n * 60_000).collect();
        assert_eq!(due(&all), wanted, "{}", fleet.about("cron"));
        let mut both = due(&halves.concat());
        both.sort();
        assert_eq!(both, wanted);
        assert!(halves[0].iter().all(|note| note.due % 120_000 == 0));
        let ends =
            ["*_*_*_*_*", "*/2_*_*_*_*", "1-59/2_*_*_*_*"].map(|who| notes("cron-end", who).len());
        assert_eq!(ends.iter().sum::<usize>(), 2 * minutes);
        fleet.assert_slept(".cron:", 1, minutes);
        (assert_on_time(&all), fleet.starts(".cron:"))
    };
    let seen = tokio::join!(one(), one(), one(), one(), one());
    say!("{near:?}: worst lateness and starts {seen:?}");
}

#[test]
fn crons_run_once_each_in_memory() {
    run(crons(Near::Stays, 3));
}

#[test]
fn crons_run_once_each_from_a_sleep() {
    run(crons(Near::Leaves, 3));
}

async fn workflows(near: Near) {
    let fleet = Fleet::new(near).await;
    let node = fleet.start("node", &[]).await;
    let modes = [
        ("sleep", 1_000),
        ("sleep", 7_000),
        ("long", 6_000),
        ("event", 0),
        ("timeout", 7_000),
        ("retry", 5_000),
    ];
    let mut names = Vec::new();
    for copy in 0..25 {
        for (mode, ms) in modes {
            let who = format!("{mode}-{ms}-{copy}");
            let ask = serde_json::json!({ "who": who, "mode": mode, "ms": ms });
            node.ask("/flow", ask).await;
            names.push((who, mode));
        }
    }
    seconds(9).await;
    for (who, _) in names.iter().filter(|(_, mode)| *mode == "event") {
        assert_eq!(fleet.notes("after", who).len(), 0);
        node.ask("/event", serde_json::json!({ "who": who })).await;
    }
    for (who, _) in &names {
        fleet.expect("after", who, 1, 60).await;
    }
    let starts = fleet.starts("__Workflow");
    seconds(6).await;
    let mut worst = BTreeMap::new();
    for (who, mode) in &names {
        let after = fleet.notes("after", who);
        assert_eq!(after.len(), 1, "{after:?}");
        let steps = |what| fleet.notes(what, who).len();
        match *mode {
            "sleep" => assert_eq!(steps("before"), 1, "{who}"),
            "long" => assert_eq!((steps("start"), steps("worked")), (1, 1), "{who}"),
            "retry" => {
                let tries = fleet.notes("try", who);
                assert_eq!(tries.len(), 3, "{tries:?}");
                for (n, pair) in tries.windows(2).enumerate() {
                    assert_eq!(pair[0].extra, n as i64 + 1);
                    let waited = pair[1].now - pair[0].now;
                    assert!((5_000..5_000 + LATE_MS).contains(&waited), "{tries:?}");
                }
            }
            _ => {}
        }
        if matches!(*mode, "sleep" | "event" | "timeout") {
            let late = worst.entry(*mode).or_insert(0);
            *late = assert_on_time(&after).max(*late);
        }
        let status = node.ask("/status", serde_json::json!({ "who": who })).await;
        assert!(status.contains("complete"), "{who}: {status}");
    }
    let slept = starts.values().filter(|starts| **starts > 1).count();
    say!(
        "{near:?}: worst lateness {worst:?}, {slept} of {} slept",
        starts.len()
    );
}

#[test]
fn workflows_go_on_in_memory() {
    run(workflows(Near::Stays));
}

#[test]
fn workflows_go_on_after_a_sleep() {
    run(workflows(Near::Leaves));
}

async fn queues(near: Near) {
    let fleet = Fleet::new(near).await;
    let node = fleet.start("node", &[]).await;
    let mut names = Vec::new();
    // Each round finds the brokers asleep, where they sleep at all.
    for round in 0..5 {
        for (queue, ask) in [
            ("QUICK", serde_json::json!({ "delaySeconds": 7 })),
            ("QUICK", serde_json::json!({})),
            ("SLOW", serde_json::json!({ "run": 6_000 })),
            ("AGAIN", serde_json::json!({ "fails": 2, "again": 5 })),
            ("BATCH", serde_json::json!({})),
        ] {
            let mut ask = ask;
            let who = format!("{queue}-{}-{round}", ask["delaySeconds"]);
            ask["who"] = who.clone().into();
            ask["queue"] = queue.into();
            node.ask("/send", ask).await;
            names.push((who, queue));
        }
        seconds(14).await;
    }
    seconds(6).await;
    let mut worst = BTreeMap::new();
    for (who, queue) in &names {
        let got = fleet.notes("got", who);
        assert_eq!(
            got.len(),
            if *queue == "AGAIN" { 3 } else { 1 },
            "{who} {got:?}\n{}",
            fleet.about("ueue")
        );
        // A batch of one waits for others, for five seconds.
        let waits = if *queue == "BATCH" { 5_000 } else { 0 };
        let late = got[0].late() - waits;
        assert!((0..LATE_MS).contains(&late), "{got:?}");
        for pair in got.windows(2) {
            let waited = pair[1].now - pair[0].now;
            assert!((5_000..5_000 + LATE_MS).contains(&waited), "{got:?}");
        }
        let entry = worst.entry(*queue).or_insert(0);
        *entry = late.max(*entry);
    }
    let starts = fleet.starts("__Queue:");
    say!("{near:?}: worst lateness {worst:?}, starts {starts:?}");
    if near == Near::Leaves {
        assert!(starts.values().all(|starts| *starts >= 5), "{starts:?}");
    }
}

#[test]
fn queues_deliver_in_memory() {
    run(queues(Near::Stays));
}

#[test]
fn queues_deliver_after_a_sleep() {
    run(queues(Near::Leaves));
}

/// Two nodes, whose writes are on the disk of the other one before the bucket
/// has them.
const PAIR: [(&str, &str); 3] = [
    ("CELLD_DURABILITY", "fleet"),
    // A slow test machine must not cost a node its only follower.
    ("CELLD_LOG_EVICT_BUDGET_MS", "30000"),
    ("CELLD_LOG_EVICT_BACKSTOP_MS", "30000"),
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Kill,
    Stop,
}

/// The objects of a node sleep, and the node goes. Whatever each was to do comes
/// on the other node: once, and on time unless the lease of a killed node still
/// ran.
async fn node_goes(near: Near, end: End, slow: bool) {
    let fleet = Fleet::new(near).await;
    let env = [&PAIR[..], &[("CELLD_WAKER_TICK_MS", "2000")]].concat();
    let env = if slow { &env[..] } else { &PAIR[..] };
    let (first, second) = tokio::join!(fleet.start("first", env), fleet.start("second", env));
    while fleet.log().matches("fleet acks enabled").count() < 2 {
        seconds(1).await;
    }
    // The start of the broker is not to be a part of any delay.
    let warm = serde_json::json!({ "who": "warm", "queue": "QUICK" });
    first.ask("/send", warm).await;
    let armed = now_ms();
    let mut names = Vec::new();
    let (mut asks, mut sends) = (Vec::new(), Vec::new());
    for step in 0..30 {
        let who = format!("bell{step}");
        let at = armed + 14_000 + step * 1_000;
        names.push(("ring", who.clone()));
        asks.push(("/arm", serde_json::json!({ "who": who, "at": at })));
        if step % 3 == 0 {
            let who = format!("flow{step}");
            names.push(("after", who.clone()));
            let ms = 14_000 + step * 1_000;
            let ask = serde_json::json!({ "who": who, "mode": "sleep", "ms": ms });
            asks.push(("/flow", ask));
            let who = format!("message{step}");
            names.push(("got", who.clone()));
            let ask = serde_json::json!(
                { "who": who, "queue": "QUICK", "delaySeconds": 14 + step });
            sends.push(("/send", ask));
        }
    }
    // A message counts its delay from its arrival, so none may wait behind the start
    // of forty objects.
    for asks in [sends, asks] {
        let asks = asks.into_iter().map(|(path, ask)| first.ask(path, ask));
        futures_util::future::join_all(asks).await;
    }
    seconds(6).await;
    if slow {
        // An object now takes longer to wake than its idle time and than the
        // time between two scans for alarms.
        (fleet.bucket).slow_down(|_, key| match key.contains("cells/") {
            true => Duration::from_millis(1_000),
            false => Duration::ZERO,
        });
    }
    tokio::time::sleep(Duration::from_millis(
        (armed + 12_000 - now_ms()).max(0) as u64
    ))
    .await;
    let before = fleet.starts("Bell:").len();
    let gone = now_ms();
    match end {
        End::Kill => first.kill().await,
        End::Stop => first.stop().await,
    }
    let left = now_ms();
    for (what, who) in &names {
        fleet.expect(what, who, 1, 90).await;
    }
    seconds(8).await;
    let mut late = Vec::new();
    for (what, who) in &names {
        let notes = fleet.notes(what, who);
        assert_eq!(notes.len(), 1, "{notes:?}");
        late.push((notes[0].due - gone, notes[0].late()));
    }
    late.sort();
    let starts = fleet.starts("Bell:");
    let most = starts.values().max().unwrap();
    say!(
        "{near:?} {end:?} slow {slow}: the node took {} ms to go; due after the end, and how late: \
         {late:?}; {before} objects came to memory at most {most} times",
        left - gone
    );
    for (due, late) in late {
        assert!(late >= 0, "{due} {late}");
        let limit = match (end, slow) {
            // The lease runs for ten seconds and is looked at every few.
            (End::Kill, false) => (24_000 - due).max(LATE_MS),
            (End::Stop, false) => LATE_MS,
            (_, true) => (45_000 - due).max(15_000),
        };
        assert!(late < limit, "due {due} ms after the end: {late} ms late");
    }
    // Once on the first node, once on the second, and once more for a scan that
    // is ahead of the alarm. An object that wakes slowly may meet two such scans.
    assert!(*most <= if slow { 4 } else { 3 }, "{starts:?}");
    drop(second);
}

#[test]
fn a_peer_rings_for_a_killed_node_in_memory() {
    run(node_goes(Near::Stays, End::Kill, false));
}

#[test]
fn a_peer_rings_for_a_killed_node_asleep() {
    run(node_goes(Near::Leaves, End::Kill, false));
}

#[test]
fn a_peer_rings_for_a_stopped_node_in_memory() {
    run(node_goes(Near::Stays, End::Stop, false));
}

#[test]
fn a_peer_rings_for_a_stopped_node_asleep() {
    run(node_goes(Near::Leaves, End::Stop, false));
}

#[test]
fn a_peer_that_wakes_slowly_rings_for_a_killed_node() {
    run(node_goes(Near::Leaves, End::Kill, true));
}

/// An object takes longer to wake than its idle time and than the time between
/// two scans. It must not fall asleep over that and start again.
#[test]
fn an_object_that_wakes_slowly_rings_once_and_wakes_once() {
    run(async {
        let fleet = Fleet::new(Near::Leaves).await;
        let node = (fleet.start("node", &[("CELLD_WAKER_TICK_MS", "2000")])).await;
        let names = ["a", "b", "c", "d", "e"];
        let at = now_ms() + 20_000;
        for who in names {
            let ask = serde_json::json!({ "who": who, "at": at, "every": 15_000, "times": 5 });
            node.ask("/arm", ask).await;
        }
        seconds(6).await;
        (fleet.bucket).slow_down(|verb, key| {
            match key.contains("cells/") && (verb == "GET" || verb == "LIST") {
                true => Duration::from_millis(4_000),
                false => Duration::ZERO,
            }
        });
        for who in names {
            fleet.expect("end", who, 5, 180).await;
        }
        seconds(8).await;
        let starts = fleet.starts("Bell:");
        let rings: Vec<_> = names.iter().map(|who| fleet.notes("ring", who)).collect();
        let late: Vec<Vec<_>> = (rings.iter())
            .map(|rings| rings.iter().map(Note::late).collect())
            .collect();
        say!("lateness {late:?}, starts {starts:?}");
        for rings in &rings {
            assert_eq!(rings.len(), 5, "{rings:?}");
            assert!(rings.iter().all(|ring| (0..12_000).contains(&ring.late())));
        }
        // One for each ring, and at most one to arm it and one for a scan ahead. An alarm that
        // came late leaves less than the usual pause until the next one, and an object may
        // stay in memory over that.
        assert!(
            starts.values().all(|starts| (3..=7).contains(starts)),
            "{starts:?}"
        );
    });
}

/// The requests to the bucket that periodic alarms cost, without those of the
/// node itself.
async fn requests(near: Near, objects: usize) -> BTreeMap<String, usize> {
    let fleet = Fleet::new(near).await;
    let node = fleet.start("node", &[]).await;
    let first = now_ms() + 5_000;
    for who in 0..objects {
        let ask = serde_json::json!(
            { "who": who.to_string(), "at": first, "every": 8_000, "times": 100 });
        node.ask("/arm", ask).await;
    }
    let until = async |at: i64| {
        tokio::time::sleep(Duration::from_millis((at - now_ms()).max(0) as u64)).await;
    };
    // From the middle between two rings to the middle ten rings later.
    until(first + 12_000).await;
    let before = fleet.bucket.counts();
    until(first + 92_000).await;
    let mut counts = fleet.bucket.counts();
    for (what, count) in &mut counts {
        *count -= before.get(what).unwrap_or(&0);
    }
    if objects > 0 {
        fleet.assert_slept("Bell:", objects, 10);
    }
    counts
}

#[test]
fn a_ring_from_a_sleep_costs_a_bounded_number_of_requests() {
    run(async {
        const OBJECTS: usize = 10;
        let (idle, stays, leaves) = tokio::join!(
            requests(Near::Stays, 0),
            requests(Near::Stays, OBJECTS),
            requests(Near::Leaves, OBJECTS)
        );
        let per_ring = |counts: &BTreeMap<String, usize>| {
            let mut each = BTreeMap::new();
            for (what, count) in counts {
                let own = count.saturating_sub(*idle.get(what).unwrap_or(&0));
                each.insert(what.clone(), own as f64 / (OBJECTS * 10) as f64);
            }
            each
        };
        let (stays, leaves) = (per_ring(&stays), per_ring(&leaves));
        let sum = |each: &BTreeMap<String, f64>| each.values().sum::<f64>();
        say!("idle node: {idle:?}\nper ring in memory {:.1}: {stays:.1?}\nper ring from a sleep {:.1}: {leaves:.1?}", sum(&stays), sum(&leaves));
        assert!(sum(&stays) < 100.0 && sum(&leaves) < 100.0);
    });
}

/// The budget of a handler cuts a Workflow in a step. The step has to start
/// again, and is quick then.
async fn workflow_over_its_budget(near: Near) {
    let fleet = Fleet::new(near).await;
    let node = fleet
        .start("node", &[("CELLD_HANDLER_BUDGET_S", "4")])
        .await;
    let names = ["a", "b", "c", "d", "e"];
    for who in names {
        let ask = serde_json::json!({ "who": who, "mode": "over", "ms": 7_000 });
        node.ask("/flow", ask).await;
    }
    seconds(75).await;
    let count = |what| names.map(|who| fleet.notes(what, who).len());
    let mut states = Vec::new();
    for who in names {
        states.push(node.ask("/status", serde_json::json!({ "who": who })).await);
    }
    say!(
        "{near:?}: starts of the step {:?}, ends {:?}, {states:?}",
        count("start"),
        count("after")
    );
    assert_eq!(count("after"), [1; 5]);
}

#[test]
fn a_workflow_goes_on_after_its_budget_in_memory() {
    run(workflow_over_its_budget(Near::Stays));
}

#[test]
fn a_workflow_goes_on_after_its_budget_from_a_sleep() {
    run(workflow_over_its_budget(Near::Leaves));
}

/// The run of one expression is still going when another one is due.
async fn cron_beside_a_long_one(near: Near) {
    let one = async || {
        let crons = r#""*/2 * * * *", "1-59/2 * * * *""#;
        let fleet = Fleet::with_crons(near, crons, 65_000).await;
        let _node = fleet.start("node", &[]).await;
        let first = next_minute(1_500);
        tokio::time::sleep(Duration::from_millis((first + 200_000 - now_ms()) as u64)).await;
        let mut runs = [
            fleet.notes("cron", "*/2_*_*_*_*"),
            fleet.notes("cron", "1-59/2_*_*_*_*"),
        ]
        .concat();
        runs.sort_by_key(|run| run.now);
        runs.iter()
            .map(|run| (run.due - first) / 60_000)
            .collect::<Vec<_>>()
    };
    let seen = tokio::join!(one(), one(), one(), one(), one());
    say!("{near:?}: the minutes that ran of 0, 1, 2: {seen:?}");
    for runs in [seen.0, seen.1, seen.2, seen.3, seen.4] {
        assert!(runs.contains(&1), "the run of minute 1 is lost: {runs:?}");
    }
}

#[test]
fn a_cron_waits_for_a_long_run_of_another_in_memory() {
    run(cron_beside_a_long_one(Near::Stays));
}

#[test]
fn a_cron_waits_for_a_long_run_of_another_asleep() {
    run(cron_beside_a_long_one(Near::Leaves));
}

/// The handler of one expression always fails, and the next occurrence is late by
/// then, so it waits for the end of the retries. They end after as many runs as in
/// memory, also when the cell leaves between two of them.
async fn cron_that_always_fails(near: Near, idle_s: &str) {
    let crons = r#""*/1 * * * *", "* * * * *""#;
    let fleet = Fleet::with_crons(near, crons, 0).await;
    let mut env = vec![("CELLD_IDLE_EVICT_S", idle_s)];
    if near == Near::Leaves {
        env.push(("CELLD_ALARM_RESIDENT_MS", "0"));
    }
    let _node = fleet.start("node", &env).await;
    // Up to a minute to the first run, a minute in it, and 124 seconds of waits.
    let runs = fleet.expect("cron", "*/1_*_*_*_*", 7, 300).await;
    let first = runs[0].due;
    let waits: Vec<_> = (runs.windows(2))
        .map(|two| (two[1].now - two[0].now) / 1_000)
        .collect();
    say!("{near:?} {idle_s}: seconds between the runs {waits:?}");
    let minutes: Vec<_> = runs.iter().map(|run| (run.due - first) / 60_000).collect();
    assert_eq!(minutes, [0, 0, 0, 0, 0, 0, 1], "{waits:?}");
    for (wait, least) in waits[1..].iter().zip([8, 16, 32, 64]) {
        assert!(*wait >= least, "{waits:?}");
    }
    fleet.assert_slept(".cron:", 1, 4);

    // The other expression runs once for each occurrence.
    seconds(5).await;
    let other = fleet.notes("cron", "*_*_*_*_*");
    let minutes: Vec<_> = (other.iter())
        .map(|run| (run.due - first) / 60_000)
        .collect();
    assert_eq!(minutes, [0, 1], "{}", fleet.about("cron"));
}

#[test]
fn a_cron_that_always_fails_ends_its_retries_in_memory() {
    run(cron_that_always_fails(Near::Stays, IDLE_S));
}

#[test]
fn a_cron_that_always_fails_ends_its_retries_asleep() {
    run(async {
        tokio::join!(
            cron_that_always_fails(Near::Leaves, "1"),
            cron_that_always_fails(Near::Leaves, "10")
        );
    });
}

/// A deployment takes the consumer away while it has a batch. The broker then has
/// nothing to do before the message is four days old, so it sleeps.
#[test]
fn a_queue_that_lost_its_consumer_rests() {
    run(async {
        let fleet = Fleet::new(Near::Leaves).await;
        let env = [
            ("CELLD_DEPLOY_POLL_S", "1"),
            ("CELLD_HANDLER_BUDGET_S", "10"),
        ];
        let node = fleet.start("node", &env).await;
        let ask = serde_json::json!({ "who": "a", "queue": "SLOW", "run": 8_000 });
        node.ask("/send", ask).await;
        fleet.expect("got", "a", 1, 10).await;
        let consumer = r#"{"queue":"slow","max_batch_timeout":0},"#;
        assert!(CONFIG.contains(consumer));
        let config = CONFIG.replace("CRONS", "").replace(consumer, "");
        fleet.deploy(&config).await;
        // The lease takes the wait for a place, the budget and the deadline of an
        // operation: 26 seconds.
        seconds(35).await;
        let before = fleet.bucket.counts();
        seconds(20).await;
        let after = fleet.bucket.counts();
        let puts = |counts: &BTreeMap<String, usize>| *counts.get("PUT wake entry").unwrap_or(&0);
        let more: BTreeMap<_, _> = (after.iter())
            .map(|(what, count)| (what, count - before.get(what).unwrap_or(&0)))
            .collect();
        say!("in 20 seconds {more:?}");
        assert!(fleet.log().contains("deployment_adopted"));
        assert!(puts(&after) - puts(&before) < 5, "{before:?} {after:?}");
    });
}
