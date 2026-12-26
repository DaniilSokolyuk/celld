// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Objects that sleep after a moment without work, over a bucket that writes down each
//! request. Production has `CELLD_IDLE_EVICT_S=10`; the tests take 1 to be quick. Each
//! test proves that the object slept: every wake runs its constructor again.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

#[path = "support/s3_of_database.rs"]
mod s3;

use s3::{Call, Fault, S3};

const CONFIG: &str = r#"{
  "name":"sleepers", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const use = (sql, url) => {
  sql.exec("CREATE TABLE IF NOT EXISTS kept (value INTEGER)");
  const megabytes = Number(url.searchParams.get("fill") ?? 0);
  if (megabytes) {
    sql.exec("CREATE TABLE IF NOT EXISTS base (id INTEGER PRIMARY KEY, fill BLOB)");
    for (let i = 0; i < megabytes; i++) sql.exec("INSERT INTO base (fill) VALUES (randomblob(1000000))");
  }
  const put = url.searchParams.get("put");
  if (put) sql.exec("INSERT INTO kept VALUES (?)", Number(put));
  return sql.exec("SELECT value FROM kept ORDER BY rowid").toArray().map((row) => row.value);
};
const LOADED = `
  import { DurableObject } from "cloudflare:workers";
  const use = ${use};
  export class Loaded extends DurableObject {
    use(url) { return use(this.ctx.storage.sql, new URL(url)); }
  }
`;
export class Child extends DurableObject {
  use(url) { return use(this.ctx.storage.sql, new URL(url)); }
}
export class Room extends DurableObject {
  born = crypto.randomUUID();
  alarm() {
    this.ctx.storage.sql.exec("INSERT INTO kept VALUES (7777)");
  }
  async fetch(request) {
    let kept;
    const url = new URL(request.url);
    if (url.pathname.startsWith("/facet") && !url.searchParams.has("root")) {
      if (url.searchParams.has("delete")) this.ctx.facets.delete("child");
      const loaded = () => this.env.LOADER.get("loaded", () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "loaded.js",
        modules: { "loaded.js": LOADED },
      })).getDurableObjectClass("Loaded");
      const child = this.ctx.facets.get("child", () => ({
        class: url.pathname.startsWith("/facet-loaded") ? loaded() : this.ctx.exports.Child,
      }));
      kept = await child.use(request.url);
    } else {
      kept = use(this.ctx.storage.sql, url);
      const alarm = url.searchParams.get("alarm");
      if (alarm === "none") await this.ctx.storage.deleteAlarm();
      else if (alarm) await this.ctx.storage.setAlarm(Date.now() + Number(alarm));
    }
    return Response.json({ kept, born: this.born, id: this.ctx.id.toString() });
  }
}
export default {
  fetch(request, env) {
    const room = new URL(request.url).pathname.slice(1);
    return room ? env.ROOM.getByName(room).fetch(request) : new Response("ok");
  },
};
"#;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(400), test).await })
        .expect("the test timed out");
}

async fn deploy(root: &Path) -> S3 {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let s3 = S3::serve().await;
    let bucket = s3.open();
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
    s3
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
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

/// What an object answers.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
struct Reply {
    kept: Vec<u64>,
    /// Another value for each run of the constructor.
    born: String,
    id: String,
}

impl Reply {
    fn cell(&self) -> String {
        format!("cells/Room:{}/", self.id)
    }
}

impl Node {
    async fn start(root: &Path, s3: &S3, name: &str, env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", s3::BUCKET])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            // Pressure on the test machine must not move an object.
            .env("CELLD_MAX_RSS_MB", "0")
            .envs(s3.env())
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
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(90));
        let node = Self {
            child,
            address,
            internal,
            log,
            client: client.build().unwrap(),
        };
        let started = Instant::now();
        while node.get("/.well-known/celld/health").await.0 != 200 {
            assert!(started.elapsed().as_secs() < 60, "{}", node.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        node
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    fn logged(&self, text: &str) -> usize {
        self.log.lock().unwrap().matches(text).count()
    }

    async fn logs(&self, text: &str) {
        let started = Instant::now();
        while self.logged(text) == 0 {
            assert!(
                started.elapsed().as_secs() < 60,
                "no {text}: {}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn get(&self, path: &str) -> (u16, String) {
        let url = format!("http://{}{path}", self.address);
        match self.client.get(url).send().await {
            Ok(reply) => (
                reply.status().as_u16(),
                reply.text().await.unwrap_or_default(),
            ),
            Err(error) => (0, format!("{error:?}")),
        }
    }

    async fn ask(&self, path: &str) -> Reply {
        let (status, body) = self.get(path).await;
        assert_eq!(status, 200, "{path}: {body}\n{}", self.log());
        serde_json::from_str(&body).unwrap()
    }

    async fn state(&self) -> serde_json::Value {
        let url = format!("http://{}/state", self.internal);
        let state = self.client.get(url).send().await.unwrap().text().await;
        serde_json::from_str(&state.unwrap()).unwrap()
    }

    /// The objects in memory, and the number of those on their way out. A request can
    /// still call one of these back.
    async fn awake(&self) -> (Vec<String>, u64) {
        let state = self.state().await;
        let cells = state["residents"].as_array().unwrap().iter();
        let rooms = cells
            .map(|cell| cell.as_str().unwrap().to_owned())
            .filter(|cell| cell.starts_with("Room:"));
        (rooms.collect(), state["evicting"].as_u64().unwrap())
    }

    /// Put an object to sleep now, on the way that an idle one takes.
    async fn evict(&self, object: &Reply) {
        let url = format!("http://{}/evict/Room:{}", self.internal, object.id);
        loop {
            let reply = self.client.post(&url).send().await.unwrap();
            let status = reply.status();
            let body = reply.text().await.unwrap_or_default();
            // The entry of an alarm is on its way.
            if !body.contains("eviction_limit") && !body.contains("alarm_uncovered") {
                assert!(status.is_success(), "{status} {body}");
                return;
            }
            // A node puts four objects to sleep at once.
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
    }

    /// The bytes that Rust code holds.
    async fn allocated(&self) -> u64 {
        // The tasks of the last sleeps end first.
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        let state = self.state().await;
        state["allocator"]["allocated_bytes"].as_u64().unwrap()
    }

    /// Stop the node as a rolling restart does.
    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }

    /// Wait until no object is in memory. Returns the time that it took.
    async fn all_sleep(&self) -> Duration {
        let started = Instant::now();
        loop {
            let left = self.awake().await;
            if left == (Vec::new(), 0) {
                return started.elapsed();
            }
            assert!(
                started.elapsed().as_secs() < 90,
                "{left:?} stay awake\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// The kind of an object in the bucket, without what differs between two cycles.
fn kind(call: &Call) -> String {
    let key = &call.key;
    let name = match key.split_once("/ltx") {
        _ if key.ends_with("/own.json") => "own.json".into(),
        Some((root, below)) if root.contains("/facets") => {
            let level = below.split('/').nth(2).unwrap_or_default();
            format!("facet ltx/{level}")
        }
        Some((_, "" | "/")) => "ltx/".into(),
        Some((_, below)) => match below.split('/').nth(2) {
            Some("0000") => "L0".into(),
            Some("0001") => "L1".into(),
            Some("0008") => "L8 (fold)".into(),
            Some("0009") => "L9 (image)".into(),
            Some("") | None => "ltx/e".into(),
            Some(other) => other.to_owned(),
        },
        None => key.split('/').next().unwrap_or_default().to_owned() + "/",
    };
    format!("{} {name}", call.op)
}

/// Requests and bytes by kind.
fn table(calls: &[Call]) -> BTreeMap<String, (usize, u64)> {
    let mut table: BTreeMap<String, (usize, u64)> = BTreeMap::new();
    for call in calls {
        let (count, bytes) = table.entry(kind(call)).or_default();
        *count += 1;
        *bytes += call.bytes;
    }
    table
}

const SLEEPY: [(&str, &str); 1] = [("CELLD_IDLE_EVICT_S", "1")];

/// What one object costs for each request that wakes it.
#[derive(Debug)]
struct Cost {
    class_a: f64,
    reads: f64,
    /// The bytes that went up, and those that came down.
    up: u64,
    down: u64,
}

const COST_CYCLES: usize = 16;

/// Ask objects of several sizes again and again, with a write and without. They sleep
/// between two requests, or stay awake for as long.
async fn costs(pair: bool, sleepy: bool) -> BTreeMap<String, Cost> {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let s3 = deploy(root).await;
    let env: &[(&str, &str)] = if sleepy { &SLEEPY } else { &[] };
    let node = Node::start(root, &s3, "node", env).await;
    let second = match pair {
        true => Some(Node::start(root, &s3, "second", env).await),
        false => None,
    };
    if pair {
        node.logs("fleet acks enabled").await;
    }
    // The balance of a pair moves sleeping objects to the other node, which has to read
    // them from the bucket. That comes once, and is not a cost of a cycle.
    for node in std::iter::once(&node).chain(&second) {
        let url = format!("http://{}/rebalance/pause", node.internal);
        assert!(node
            .client
            .post(url)
            .send()
            .await
            .unwrap()
            .status()
            .is_success());
    }
    let rest = async || match sleepy {
        true => {
            // In a pair either node can own an object.
            for node in std::iter::once(&node).chain(&second) {
                node.all_sleep().await;
            }
        }
        false => tokio::time::sleep(Duration::from_millis(1_800)).await,
    };
    let mut rooms = Vec::new();
    for (name, megabytes) in [
        ("small", 0),
        ("middle", 20),
        ("facet", 0),
        ("facet-middle", 6),
    ] {
        for how in ["written", "read"] {
            let room = format!("{name}-{how}");
            let reply = node.ask(&format!("/{room}?put=0&fill={megabytes}")).await;
            rooms.push((room, reply));
        }
    }
    rest().await;
    for (room, _) in &rooms {
        node.ask(&format!("/{room}")).await;
    }
    rest().await;
    // The rows that fill a database are half of its chain, and the fold that makes one
    // image of both comes once. It is not a cost of a cycle.
    let still = Instant::now();
    let mut quiet = Instant::now();
    while quiet.elapsed() < Duration::from_secs(4) {
        assert!(still.elapsed().as_secs() < 60, "the folds do not end");
        tokio::time::sleep(Duration::from_millis(200)).await;
        if s3.take_calls().iter().any(|call| call.key.contains("/ltx")) {
            quiet = Instant::now();
        }
    }
    let mut born: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for cycle in 1..=COST_CYCLES as u64 {
        for (room, _) in &rooms {
            let written = room.ends_with("written");
            let put = if written {
                format!("?put={cycle}")
            } else {
                String::new()
            };
            let reply = node.ask(&format!("/{room}{put}")).await;
            let last = if written { cycle } else { 0 };
            assert_eq!(reply.kept, (0..=last).collect::<Vec<_>>(), "{room}");
            born.entry(room.clone()).or_default().insert(reply.born);
        }
        rest().await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let calls = s3.take_calls();
    let mut costs = BTreeMap::new();
    let per = |n: usize| n as f64 / COST_CYCLES as f64;
    for (room, reply) in &rooms {
        let lives = born[room].len();
        assert_eq!(
            lives,
            if sleepy { COST_CYCLES } else { 1 },
            "{room}: its lives"
        );
        let of = calls.iter().filter(|call| call.key.contains(&reply.id));
        let of: Vec<Call> = of.cloned().collect();
        let sum = |wanted: &dyn Fn(&Call) -> bool| {
            let bytes = of.iter().filter(|call| wanted(call)).map(|call| call.bytes);
            bytes.sum::<u64>() / COST_CYCLES as u64
        };
        let cost = Cost {
            class_a: per(of.iter().filter(|call| call.is_class_a()).count()),
            reads: per(of.iter().filter(|call| call.is_read()).count()),
            up: sum(&|call| call.is_class_a() && call.op != "LIST"),
            down: sum(&|call| call.is_read()),
        };
        eprintln!("pair {pair}, sleeps {sleepy}, {room}: {cost:?}");
        for (kind, (count, bytes)) in table(&of) {
            eprintln!(
                "    {:.2} {kind}, {} bytes",
                per(count),
                bytes / COST_CYCLES as u64
            );
        }
        costs.insert(room.clone(), cost);
    }
    for node in std::iter::once(&node).chain(&second) {
        // Each wake but the first of a node uses the copy of the last sleep.
        for line in node.log().lines() {
            let told = [
                "unknown state",
                "snapshot changed",
                "restored remote",
                "discarding local",
            ];
            let read = told.iter().any(|text| line.contains(text));
            assert!(!read || line.contains("/facets/"), "{line}");
        }
    }
    let other = calls
        .iter()
        .filter(|call| !rooms.iter().any(|(_, r)| call.key.contains(&r.id)));
    let other: Vec<Call> = other.cloned().collect();
    eprintln!(
        "pair {pair}, sleeps {sleepy}, not of an object: {:?}",
        table(&other)
    );
    drop(second);
    costs
}

/// The most that a cycle may cost, with a write and without.
fn within(
    costs: &BTreeMap<String, Cost>,
    name: &str,
    class_a: f64,
    reads: f64,
    up: u64,
    down: u64,
) {
    for how in ["written", "read"] {
        let cost = &costs[&format!("{name}-{how}")];
        assert!(cost.class_a <= class_a, "{name}-{how}: {cost:?}");
        assert!(cost.reads <= reads, "{name}-{how}: {cost:?}");
        assert!(cost.up <= up && cost.down <= down, "{name}-{how}: {cost:?}");
    }
}

/// `cargo test --test short_sleep_database requests -- --nocapture` names each request.
#[test]
fn database_the_requests_of_a_sleep_and_a_wake_stay_few() {
    run(async {
        let costs = costs(false, true).await;
        within(&costs, "small", 5.5, 2.5, 10_000, 1_000);
        within(&costs, "middle", 6.0, 6.0, 10_000, 10_000);
        within(&costs, "facet", 11.0, 3.0, 20_000, 10_000);
        within(&costs, "facet-middle", 11.0, 6.0, 20_000, 20_000);
    });
}

#[test]
fn database_the_requests_of_a_sleep_and_a_wake_stay_few_in_a_pair() {
    run(async {
        let costs = costs(true, true).await;
        within(&costs, "small", 3.5, 2.5, 10_000, 1_000);
        within(&costs, "middle", 5.0, 6.0, 10_000, 10_000);
        within(&costs, "facet", 7.0, 3.0, 20_000, 10_000);
        within(&costs, "facet-middle", 8.0, 6.0, 20_000, 20_000);
    });
}

/// A facet of the class of its object and one of a loaded Worker, which has an isolate of
/// its own, go on from their copies. One that is deleted and made again does not.
#[test]
fn database_a_facet_that_sleeps_keeps_its_copy() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let node = Node::start(root, &s3, "node", &[]).await;
        let reused = |object: &Reply| {
            let of = format!("{}/facets/", object.id);
            let log = node.log();
            let lines = log.lines().filter(|line| line.contains(&of));
            let lines: Vec<_> = lines.collect();
            let told = |text| lines.iter().filter(|line| line.contains(text)).count();
            (
                told("reused local"),
                told("restored remote") + told("outlived"),
            )
        };
        for room in ["facet", "facet-loaded"] {
            let object = node.ask(&format!("/{room}?put=0&fill=6")).await;
            for value in 1..=10 {
                node.evict(&object).await;
                s3.take_calls();
                let reply = node.ask(&format!("/{room}?put={value}")).await;
                assert_eq!(reply.kept, (0..=value).collect::<Vec<_>>());
                let calls = s3.take_calls();
                let down = calls.iter().filter(|call| call.is_read());
                let down: u64 = down.map(|call| call.bytes).sum();
                assert!(down < 200_000, "{room} {value}: {down} bytes");
            }
            assert_eq!(reused(&object), (10, 0), "{room}: {}", node.log());

            // It is not open when it is deleted.
            node.evict(&object).await;
            let reply = node.ask(&format!("/{room}?delete=1&put=77")).await;
            assert_eq!(reply.kept, [77], "{room}");
            node.evict(&object).await;
            assert_eq!(node.ask(&format!("/{room}")).await.kept, [77], "{room}");
        }
    });
}

/// The only node of a fleet stops, with a bucket that needs its time for each release. It
/// gives up on a handoff that gets no further for 15 seconds, and this one does get on.
#[test]
fn a_stop_without_another_node_releases_every_object() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let env = [
            ("CELLD_RELEASES", "1"),
            ("CELLD_SHUTDOWN_TOTAL_MS", "24000"),
        ];
        let node = Node::start(root, &s3, "node", &env).await;
        let mut objects = Vec::new();
        for n in 0..28 {
            objects.push(node.ask(&format!("/room{n}?put={n}")).await);
        }
        s3.misbehave(
            |call| match call.op == "CAS" && call.key.ends_with("own.json") {
                true => Fault::Slow(Duration::from_millis(600)),
                false => Fault::None,
            },
        );
        let started = Instant::now();
        node.stop().await;
        let took = started.elapsed();
        s3.behave();
        let bucket = s3.open();
        for (n, object) in objects.iter().enumerate() {
            let key = format!("{}own.json", object.cell());
            let (record, _) = bucket.get(&key).await.unwrap().unwrap();
            let record: serde_json::Value = serde_json::from_slice(&record).unwrap();
            assert_eq!(record["node"], "", "object {n} after {took:?}");
        }
        assert!(
            took > Duration::from_secs(16),
            "{took:?} is no test of the limit"
        );
    });
}

/// To compare with.
#[test]
#[ignore = "a measurement"]
fn database_the_requests_of_an_object_that_stays_awake() {
    run(async {
        for pair in [false, true] {
            costs(pair, false).await;
        }
    });
}

/// The size from which a database is paged in, and how fast the rest of it follows.
const PAGED: [(&str, &str); 2] = [
    ("CELLD_LTX_PAGED_MIN_MB", "16"),
    ("CELLD_LTX_HYDRATE_MBPS", "8"),
];

/// A paged object of 40 MB on a node that has only the bucket. Its fill takes 5 seconds at
/// 8 MiB a second, as one of 500 MB does not end within 10 seconds at the default of 16.
/// It is asked again whenever it has slept. Returns the bytes that came down and whether
/// the fill ended, after each wake.
async fn paged_wakes(idle_s: &str, mib_a_second: &str, wakes: usize) -> Vec<(u64, bool)> {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let s3 = deploy(root).await;
    let first = Node::start(root, &s3, "first", &SLEEPY).await;
    let object = first.ask("/room?put=1").await;
    // One write of 40 MB can outlast the time of its proof on a busy machine.
    for _ in 0..8 {
        first.ask("/room?fill=5").await;
    }
    first.all_sleep().await;
    first.stop().await;

    let env = [
        PAGED[0],
        ("CELLD_LTX_HYDRATE_MBPS", mib_a_second),
        ("CELLD_IDLE_EVICT_S", idle_s),
    ];
    let node = Node::start(root, &s3, "second", &env).await;
    s3.take_calls();
    let mut found = Vec::new();
    let mut lives = BTreeSet::new();
    for wake in 0..wakes {
        let reply = node.ask("/room").await;
        assert_eq!(reply.kept, [1], "wake {wake}");
        lives.insert(reply.born);
        node.all_sleep().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let calls = s3.take_calls();
        let down = calls
            .iter()
            .filter(|call| call.is_read() && call.key.contains(&object.id));
        found.push((
            down.map(|call| call.bytes).sum(),
            node.logged("paged_hydrated") > 0,
        ));
    }
    assert_eq!(lives.len(), wakes, "it slept after each request");
    assert!(node.logged("paged remote replica") > 0, "{}", node.log());
    eprintln!("idle {idle_s} s: {found:?}");
    found
}

/// The fill ends while the object is awake, and the file is the copy of the next wake.
#[test]
fn database_a_paged_object_that_stays_awake_long_enough_is_filled_once() {
    run(async {
        let wakes = paged_wakes("9", "8", 3).await;
        assert!(wakes[0].1, "{wakes:?}");
        assert!(wakes[1].0 < 100_000 && wakes[2].0 < 100_000, "{wakes:?}");
    });
}

#[test]
fn database_a_paged_object_that_sleeps_before_it_is_filled_is_filled_in_the_end() {
    run(async {
        // `CELLD_SLEEP_REAL=1` takes the idle time of production.
        let wakes = match std::env::var_os("CELLD_SLEEP_REAL") {
            None => paged_wakes("1", "8", 12).await,
            Some(_) => paged_wakes("10", "2", 6).await,
        };
        assert!(wakes.last().unwrap().1, "never filled: {wakes:?}");
        let down: u64 = wakes.iter().map(|(down, _)| down).sum();
        // Every page once, and the index of each object.
        assert!(down < 46_000_000, "{down} bytes for 40 MB: {wakes:?}");
    });
}

/// What a client got through, and what it does not know.
#[derive(Default)]
struct Written {
    acknowledged: Vec<u64>,
    asked: usize,
    failed: usize,
    slowest: Duration,
}

impl Written {
    /// Write a value and keep whether it was acknowledged.
    async fn put(&mut self, node: &Node, room: &str, value: u64) -> Option<Reply> {
        let started = Instant::now();
        let (status, body) = node.get(&format!("/{room}?put={value}")).await;
        self.asked += 1;
        self.slowest = self.slowest.max(started.elapsed());
        if status != 200 {
            self.failed += 1;
            eprintln!(
                "{room}: {value} after {:?}: {status} {body}",
                started.elapsed()
            );
            return None;
        }
        self.acknowledged.push(value);
        Some(serde_json::from_str(&body).unwrap())
    }

    /// Every acknowledged row is there once, and in its order.
    fn is_in(&self, room: &str, kept: &[u64]) {
        let known: BTreeSet<_> = self.acknowledged.iter().copied().collect();
        let found: Vec<u64> = kept.iter().copied().filter(|v| known.contains(v)).collect();
        assert_eq!(found, self.acknowledged, "{room}: {kept:?}");
    }
}

/// The epochs that a cell has opened since the last look: one for each wake.
fn wakes_of(calls: &[Call], object: &Reply) -> usize {
    let own = format!("Room:{}/own.json", object.id);
    let opened = calls
        .iter()
        .filter(|call| call.op == "CAS" && call.key.ends_with(&own));
    opened.count()
}

const SLEEPERS: [(&str, u64); 4] = [("small", 0), ("middle", 20), ("facet", 0), ("facet-big", 6)];

/// Each request to the bucket takes 1.5 seconds, so a wake takes several idle times, and
/// so does a sleep. An object wakes once for a request, and sleeps after it.
#[test]
fn database_a_wake_that_is_longer_than_the_idle_time_wakes_once() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let node = Node::start(root, &s3, "node", &SLEEPY).await;
        let mut rooms = Vec::new();
        for (room, megabytes) in SLEEPERS {
            let reply = node.ask(&format!("/{room}?fill={megabytes}")).await;
            rooms.push((room, reply, Written::default()));
        }
        node.all_sleep().await;
        s3.take_calls();
        s3.misbehave(|call| match call.key.contains("cells/") {
            true => Fault::Slow(Duration::from_millis(1_500)),
            false => Fault::None,
        });
        const ROUNDS: u64 = 3;
        let mut lives = BTreeSet::new();
        for round in 1..=ROUNDS {
            let work = rooms.iter_mut().map(|(room, _, written)| {
                let node = &node;
                async move { written.put(node, room, round).await.map(|reply| reply.born) }
            });
            lives.extend(
                futures_util::future::join_all(work)
                    .await
                    .into_iter()
                    .flatten(),
            );
            let slept = node.all_sleep().await;
            eprintln!("round {round}: asleep after {slept:?}");
        }
        s3.behave();
        tokio::time::sleep(Duration::from_secs(3)).await;
        let calls = s3.take_calls();
        for (room, reply, written) in &rooms {
            eprintln!(
                "{room}: slowest {:?}, failed {}",
                written.slowest, written.failed
            );
            assert_eq!(written.failed, 0, "{room}");
            assert!(
                written.slowest > Duration::from_secs(3),
                "{room}: the wake is slow"
            );
            assert_eq!(
                wakes_of(&calls, reply),
                ROUNDS as usize,
                "{room} woke once each"
            );
        }
        assert_eq!(lives.len(), rooms.len() * ROUNDS as usize);
        node.stop().await;
        let other = Node::start(root, &s3, "other", &SLEEPY).await;
        for (room, _, written) in &rooms {
            written.is_in(room, &other.ask(&format!("/{room}")).await.kept);
        }
    });
}

/// The look at the bucket, or the upload, of a sleep takes longer than an operation may,
/// or fails. The object stays or comes back, answers, loses nothing, does not try again
/// without a pause, and sleeps when the bucket is well.
async fn a_sleep_fails(listing: bool, refuse: bool) {
    let name = format!("listing {listing}, refuse {refuse}");
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let s3 = deploy(root).await;
    let env = [SLEEPY[0], ("CELLD_OPERATION_DEADLINE_MS", "2000")];
    let node = Node::start(root, &s3, "node", &env).await;
    let mut rooms = Vec::new();
    for (room, megabytes) in SLEEPERS {
        // A write of 20 MB can take longer than this deadline, and that is not the case.
        for _ in 0..megabytes {
            node.ask(&format!("/{room}?fill=1")).await;
        }
        let reply = node.ask(&format!("/{room}")).await;
        rooms.push((room, reply, Written::default()));
    }
    node.all_sleep().await;
    for (room, _, written) in &mut rooms {
        written.put(&node, room, 1).await.unwrap();
    }
    s3.take_calls();
    s3.misbehave(move |call| {
        let sleeps = call.key.contains("/ltx/e")
            && match listing {
                true => call.op == "LIST",
                false => matches!(call.op, "PUT" | "BEGIN"),
            };
        match (sleeps, refuse) {
            (false, _) => Fault::None,
            (true, false) => Fault::Slow(Duration::from_secs(6)),
            (true, true) => Fault::Refuse,
        }
    });
    for look in 1..=2 {
        tokio::time::sleep(Duration::from_secs(8)).await;
        let calls = s3.take_calls();
        for (room, reply, _) in &rooms {
            let id = &reply.id;
            let of: Vec<Call> = calls
                .iter()
                .filter(|c| c.key.contains(id))
                .cloned()
                .collect();
            eprintln!("{name}, {look}, {room}: {:?}", table(&of));
            assert!(of.len() < 100, "{room}: {} requests in 8 s", of.len());
        }
        let started = Instant::now();
        let reads = rooms.iter().map(|(room, _, _)| {
            let node = &node;
            async move {
                (
                    *room,
                    node.get(&format!("/{room}")).await,
                    started.elapsed(),
                )
            }
        });
        for (room, (status, body), took) in futures_util::future::join_all(reads).await {
            eprintln!("{name}, {look}, {room}: a read after {took:?}: {status} {body:.200}");
        }
    }
    eprintln!("{name}: {} in memory", node.awake().await.0.len());
    s3.behave();
    let healed = Instant::now();
    for value in 2..4 {
        for (room, _, written) in &mut rooms {
            while written.put(&node, room, value).await.is_none() {
                assert!(
                    healed.elapsed().as_secs() < 40,
                    "{name}, {room}: {}",
                    node.log()
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        node.all_sleep().await;
    }
    eprintln!("{name}: well after {:?}", healed.elapsed());
    node.stop().await;
    let other = Node::start(root, &s3, "other", &SLEEPY).await;
    for (room, _, written) in &rooms {
        written.is_in(room, &other.ask(&format!("/{room}")).await.kept);
    }
}

#[test]
fn database_a_sleep_that_runs_into_the_operation_deadline_is_tried_later() {
    run(async {
        futures_util::join!(a_sleep_fails(true, false), a_sleep_fails(false, false));
    });
}

#[test]
fn database_a_sleep_that_the_bucket_refuses_is_tried_later() {
    run(async {
        futures_util::join!(a_sleep_fails(true, true), a_sleep_fails(false, true));
    });
}

/// Slow answers, refusals and answers that take longer than an idle time, at random, in
/// the middle of every sleep and wake. `CELLD_SLEEP_SEED` repeats a run.
#[test]
fn database_a_bucket_that_fails_at_random_loses_no_row_of_a_sleeper() {
    run(async {
        let seed = std::env::var("CELLD_SLEEP_SEED").map_or_else(
            |_| celld::ownership_store::now_ms(),
            |seed| seed.parse().unwrap(),
        );
        eprintln!("CELLD_SLEEP_SEED={seed}");
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let env = [
            SLEEPY[0],
            ("CELLD_OPERATION_DEADLINE_MS", "4000"),
            PAGED[0],
            PAGED[1],
        ];
        let node = Node::start(root, &s3, "node", &env).await;
        let mut rooms = Vec::new();
        for n in 0..12 {
            let (kind, megabytes) = SLEEPERS[n % 4];
            let room = format!("{kind}-{n}");
            let reply = node.ask(&format!("/{room}?fill={megabytes}")).await;
            rooms.push((room, reply, Written::default()));
        }
        s3.take_calls();
        let dice = Mutex::new(seed | 1);
        s3.misbehave(move |call| {
            let mut dice = dice.lock().unwrap();
            *dice ^= *dice << 13;
            *dice ^= *dice >> 7;
            *dice ^= *dice << 17;
            if !call.key.contains("cells/") {
                return Fault::None;
            }
            match *dice % 100 {
                0..10 => Fault::Refuse,
                10..30 => Fault::Slow(Duration::from_millis(*dice % 1_900)),
                30..32 => Fault::Slow(Duration::from_secs(12)),
                _ => Fault::None,
            }
        });
        let ends = Instant::now() + Duration::from_secs(45);
        let work = rooms.iter_mut().enumerate().map(|(n, (room, _, written))| {
            let node = &node;
            async move {
                let mut lives = BTreeSet::new();
                for value in 1.. {
                    if Instant::now() > ends {
                        break;
                    }
                    let reply = written.put(node, room, value).await;
                    lives.extend(reply.map(|reply| reply.born));
                    // Some requests come before the sleep, some during it.
                    let pause = (value * 700 + n as u64 * 310) % 3_500;
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
                lives.len()
            }
        });
        let lives = futures_util::future::join_all(work).await;
        s3.behave();
        let calls = s3.take_calls();
        let mut slept = 0;
        for ((room, reply, written), lives) in rooms.iter().zip(&lives) {
            let wakes = wakes_of(&calls, reply);
            eprintln!(
                "{room}: {} asked, {} failed, slowest {:?}, {lives} lives, {wakes} wakes",
                written.asked, written.failed, written.slowest
            );
            // A claim that got no answer is read again and repeated.
            assert!(
                wakes <= 2 * written.asked + 4,
                "{room} wakes without a request"
            );
            slept += lives;
        }
        assert!(slept > 24, "{slept}: the objects slept");
        for (room, _, written) in &mut rooms {
            // A request that the bucket holds for 12 seconds can still be on its way, and a
            // write of the same object waits behind it.
            // A write without a proof can be there all the same, so each one has its own value.
            let well = Instant::now();
            let mut value = 1_000_000;
            let reply = loop {
                if let Some(reply) = written.put(&node, room, value).await {
                    break reply;
                }
                value += 1;
                assert!(well.elapsed().as_secs() < 40, "the bucket is well again");
            };
            written.is_in(room, &reply.kept);
        }
        node.all_sleep().await;
        node.stop().await;
        let other = Node::start(root, &s3, "other", &SLEEPY).await;
        for (room, _, written) in &rooms {
            written.is_in(room, &other.ask(&format!("/{room}")).await.kept);
        }
    });
}

/// The copies on the disk go once a minute when they are over the limit. The object then
/// comes from the bucket, once for each time, and not at each wake.
#[test]
fn database_a_cache_that_is_too_small_costs_a_download_a_minute() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let env = [SLEEPY[0], ("CELLD_LOCAL_CACHE_MAX_BYTES", "1000")];
        let started = Instant::now();
        let node = Node::start(root, &s3, "node", &env).await;
        let object = node.ask("/middle?fill=20&put=0").await;
        node.all_sleep().await;
        s3.take_calls();
        let (mut cycle, mut downloads, mut after) = (0, 0, 0);
        // A few wakes after the copy has gone.
        while after < 5 {
            after += u64::from(node.logged("local_cache_pruned") > 0);
            cycle += 1;
            assert!(started.elapsed().as_secs() < 200, "nothing was pruned");
            let reply = node.ask(&format!("/middle?put={cycle}")).await;
            assert_eq!(reply.kept, (0..=cycle).collect::<Vec<_>>());
            // A fold reads the chain only after the sleep.
            let calls = s3.take_calls();
            let down = calls
                .iter()
                .filter(|c| c.is_read() && c.key.contains(&object.id));
            downloads += usize::from(down.map(|call| call.bytes).sum::<u64>() > 15_000_000);
            node.all_sleep().await;
            tokio::time::sleep(Duration::from_millis(700)).await;
            // An object that is awake has no copy that could go. So it sleeps when the
            // minute of the node is over, which began somewhat after this one.
            while (55..60).contains(&(started.elapsed().as_secs() % 60))
                || started.elapsed().as_secs() > 60 && started.elapsed().as_secs() % 60 < 8
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            s3.take_calls();
        }
        let pruned = node.logged("local_cache_pruned");
        eprintln!("{cycle} cycles, {pruned} times pruned, {downloads} downloads");
        assert!(
            cycle > 15 && (1..=pruned).contains(&downloads),
            "{cycle} {pruned} {downloads}"
        );
    });
}

/// The epochs of a cell that are in the bucket.
fn epochs_of(s3: &S3, stream: &str) -> usize {
    let prefix = format!("{stream}/ltx/e");
    let epochs = s3.keys(&prefix).into_iter().filter_map(|key| {
        let epoch = key[prefix.len()..].split('/').next()?;
        epoch.parse::<u64>().ok()
    });
    epochs.collect::<BTreeSet<_>>().len()
}

/// Wake all rooms again and again, with a write each, for so long. Returns how often.
async fn keep_waking(node: &Node, rooms: &[String], time: Duration) -> Vec<u64> {
    keep_waking_every(Duration::from_millis(2_300), node, rooms, time).await
}

async fn keep_waking_every(
    pause: Duration,
    node: &Node,
    rooms: &[String],
    time: Duration,
) -> Vec<u64> {
    let ends = Instant::now() + time;
    let work = rooms.iter().enumerate().map(|(n, room)| async move {
        // They do not come in one wave.
        let wave = n as u64 * 571 % pause.as_millis() as u64;
        tokio::time::sleep(Duration::from_millis(wave)).await;
        let mut value = 0;
        while Instant::now() < ends {
            value += 1;
            node.ask(&format!("/{room}?put={value}")).await;
            tokio::time::sleep(pause).await;
        }
        value
    });
    futures_util::future::join_all(work).await
}

/// Wake `count` rooms again and again until epoch GC has deleted something of each.
async fn epochs_go(pair: bool, count: usize, within: Duration) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let s3 = deploy(root).await;
    // In a pair a pass waits up to two seconds for a fold, so the object has to stay for
    // longer than that, as it does with an idle time of ten.
    let (idle, pause) = match pair {
        true => (("CELLD_IDLE_EVICT_S", "4"), Duration::from_secs(6)),
        false => (SLEEPY[0], Duration::from_millis(2_300)),
    };
    // The first turn of an object must find something to delete.
    let node = Node::start(root, &s3, "node", &SLEEPY).await;
    // Every fourth one writes in a facet.
    let name = |n| match n % 4 {
        3 => format!("facet{n}"),
        _ => format!("room{n}"),
    };
    let names: Vec<String> = (0..count).map(name).collect();
    let mut wakes = keep_waking(&node, &names, Duration::from_secs(12)).await;
    node.stop().await;
    let env = [idle, ("CELLD_LTX_RETENTION_SECS", "1")];
    let node = Node::start(root, &s3, "node", &env).await;
    let second = match pair {
        true => Some(Node::start(root, &s3, "second", &env).await),
        false => None,
    };
    if second.is_some() {
        node.logs("fleet acks enabled").await;
    }
    let mut rooms = Vec::new();
    for name in &names {
        let reply = node.ask(&format!("/{name}")).await;
        let facets = format!("{}facets/", reply.cell());
        let facet = s3.keys(&facets).into_iter().next();
        let facet = facet.map(|key| key[..key.find("/ltx/").unwrap()].to_string());
        rooms.push((facet.unwrap_or_else(|| reply.cell()), name.clone()));
    }
    let started = Instant::now();
    loop {
        // An object can be asleep at a pass, so nobody knows how many it takes.
        let more = keep_waking_every(pause, &node, &names, Duration::from_secs(20)).await;
        for (all, more) in wakes.iter_mut().zip(more) {
            *all += more;
        }
        let reached = rooms.iter().zip(&wakes).map(|((cell, _), wakes)| {
            let left = epochs_of(&s3, cell.trim_end_matches('/'));
            if (left as u64) < *wakes {
                'x'
            } else {
                '-'
            }
        });
        let reached: String = reached.collect();
        eprintln!("{:?}, x had a turn: {reached}", started.elapsed());
        if !reached.contains('-') {
            break;
        }
        assert!(started.elapsed() < within, "{reached}");
    }
}

/// Epoch GC runs every five seconds and looks at the objects that are awake then. One that
/// sleeps in between keeps its place in the queue.
#[test]
fn database_epoch_gc_reaches_every_object_that_sleeps_often() {
    // The passes of 90 seconds have a hundred places.
    run(epochs_go(false, 90, Duration::from_secs(200)));
}

/// The rows of a pair are in bundles until an object sleeps, and epoch GC needs an object
/// of the epoch that is awake. The pass that makes it is also the one that uses it.
#[test]
fn database_epoch_gc_in_a_pair_reaches_objects_that_sleep_often() {
    run(epochs_go(true, 8, Duration::from_secs(120)));
}

/// Epoch GC lists the epochs that wait for their grace once in a pass, and it waits five
/// minutes before it does so again, also when the cell has slept since.
#[test]
fn database_epoch_gc_of_an_object_that_sleeps_often_lists_little() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let env = [SLEEPY[0], ("CELLD_LTX_RETENTION_SECS", "3600")];
        let node = Node::start(root, &s3, "node", &env).await;
        // One object can be asleep at every pass, or awake at every one.
        let rooms: Vec<String> = (0..4).map(|n| format!("room{n}")).collect();
        for room in &rooms {
            let object = node.ask(&format!("/{room}")).await;
            for value in 0..70 {
                node.ask(&format!("/{room}?put={value}")).await;
                node.evict(&object).await;
            }
        }
        s3.take_calls();
        let time = Duration::from_secs(100);
        let wakes: u64 = keep_waking(&node, &rooms, time).await.iter().sum();
        let calls = s3.take_calls();
        let of = calls.iter().filter(|call| call.key.contains("cells/Room"));
        let listings = of.filter(|call| call.op == "LIST").count() as u64;
        eprintln!("{wakes} wakes in {time:?}: {listings} listings");
        // A sleep has two. One look at each object, and no other within five minutes.
        let most = 2 * wakes + 4 * rooms.len() as u64;
        assert!(listings < most, "{listings} listings for {wakes} wakes");
    });
}

/// How much a node holds for each sleep that is over.
#[test]
#[ignore = "a measurement"]
fn database_the_memory_that_a_node_keeps_for_each_sleep() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let node = Node::start(root, &s3, "node", &[("RUST_LOG", "warn")]).await;
        let cycles = async |rounds: usize| {
            let rooms = (0..8).map(|n| {
                let node = &node;
                async move {
                    for _ in 0..rounds {
                        let object = node.ask(&format!("/room{n}")).await;
                        node.evict(&object).await;
                    }
                }
            });
            futures_util::future::join_all(rooms).await;
            s3.take_calls();
            node.allocated().await
        };
        cycles(100).await;
        let mut before = cycles(100).await;
        for look in 1..=5 {
            let after = cycles(500).await;
            let grown = after as i64 - before as i64;
            eprintln!(
                "look {look}: {before} -> {after}, {} bytes for each of 4000 sleeps",
                grown / 4000
            );
            before = after;
        }
    });
}

/// A test needs `OPENINGS` of each object, and `CELLD_OPENINGS=100` measures more.
fn openings() -> usize {
    std::env::var("CELLD_OPENINGS").map_or(12, |count| count.parse().unwrap())
}

/// The objects of a cell in the bucket, below its history.
fn history(s3: &S3, object: &Reply) -> Vec<String> {
    let of = |below| s3.keys(&format!("{}{below}/", object.cell()));
    [of("ltx"), of("facets")].concat()
}

fn middle(times: &mut [Duration]) -> Duration {
    times.sort();
    times[times.len() / 2]
}

/// Open objects again and again and read, and then write to them in new epochs.
async fn opened_and_read(pair: bool) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let s3 = deploy(root).await;
    // The last object is read from the bucket page by page.
    let env = [
        ("CELLD_IDLE_EVICT_S", "600"),
        ("CELLD_LTX_PAGED_MIN_MB", "30"),
    ];
    let node = Node::start(root, &s3, "node", &env).await;
    let second = match pair {
        true => Some(Node::start(root, &s3, "second", &env).await),
        false => None,
    };
    if pair {
        node.logs("fleet acks enabled").await;
    }
    for node in std::iter::once(&node).chain(&second) {
        let url = format!("http://{}/rebalance/pause", node.internal);
        node.client.post(url).send().await.unwrap();
    }
    let mut rooms = Vec::new();
    for (room, megabytes, how) in [
        ("small", 0, ""),
        ("large", 12, ""),
        ("facet", 0, ""),
        ("facet-large", 6, ""),
        ("paged", 40, ""),
        ("armed", 0, "&alarm=86400000"),
        ("disarmed", 0, "&alarm=86400000"),
    ] {
        let reply = node
            .ask(&format!("/{room}?put=1&fill={megabytes}{how}"))
            .await;
        rooms.push((room, reply));
    }
    node.ask("/disarmed?alarm=none").await;
    // Either node can own an object.
    let evict = async |object: &Reply| {
        node.evict(object).await;
        if let Some(second) = &second {
            second.evict(object).await;
        }
    };
    // What the first sleep leaves to do, a fold above all, ends before the count.
    for _ in 0..2 {
        for (room, reply) in &rooms {
            evict(reply).await;
            node.ask(&format!("/{room}")).await;
        }
    }
    let mut quiet = Instant::now();
    while quiet.elapsed() < Duration::from_secs(3) {
        tokio::time::sleep(Duration::from_millis(200)).await;
        if s3.take_calls().iter().any(|call| call.key.contains("/ltx")) {
            quiet = Instant::now();
        }
    }
    if let Ok(ms) = std::env::var("CELLD_S3_MS") {
        let answer = Duration::from_millis(ms.parse().unwrap());
        s3.misbehave(move |_| Fault::Slow(answer));
    }
    let count = openings();
    let mut changed = Vec::new();
    for (room, reply) in &rooms {
        let before = history(&s3, reply);
        assert!(!before.is_empty(), "{room}");
        s3.take_calls();
        let (mut opened, mut lives) = (Vec::new(), BTreeSet::new());
        for _ in 0..count {
            evict(reply).await;
            let started = Instant::now();
            let read = node.ask(&format!("/{room}")).await;
            opened.push(started.elapsed());
            assert_eq!(read.kept, [1], "{room}");
            lives.insert(read.born);
        }
        assert_eq!(lives.len(), count, "{room} is opened each time");
        let calls = s3.take_calls();
        let of = calls.iter().filter(|call| call.key.contains(&reply.id));
        let of: Vec<Call> = of.cloned().collect();
        eprintln!("pair {pair}, {room}, {count} openings: {:?}", table(&of));
        let after = history(&s3, reply);
        if before != after {
            changed.push(room.to_string());
        }
        // The first write of an epoch, each time.
        let mut wrote = Vec::new();
        let mut kept = vec![1];
        for value in 2..2 + count.min(20) as u64 {
            evict(reply).await;
            node.ask(&format!("/{room}")).await;
            let started = Instant::now();
            kept.push(value);
            let written = node.ask(&format!("/{room}?put={value}")).await;
            wrote.push(started.elapsed());
            assert_eq!(written.kept, kept, "{room}");
        }
        evict(reply).await;
        assert_eq!(node.ask(&format!("/{room}")).await.kept, kept, "{room}");
        eprintln!(
            "pair {pair}, {room}: an open {:?}, a first write {:?}",
            middle(&mut opened),
            middle(&mut wrote)
        );
    }
    assert!(
        changed.is_empty(),
        "a read changed the history of {changed:?}"
    );
}

/// `CELLD_OPENINGS=100 cargo test --test short_sleep_database without_a_write -- --nocapture`
/// counts the requests, and `CELLD_S3_MS=30` makes the bucket answer after that time.
#[test]
fn database_an_open_without_a_write_leaves_the_history_alone() {
    run(opened_and_read(false));
}

#[test]
fn database_an_open_without_a_write_leaves_the_history_alone_in_a_pair() {
    run(opened_and_read(true));
}

/// The bucket takes no row, so the first write of an epoch, and the marker before it, are
/// on this node and on its follower alone. The follower confirms the write all the same.
/// Then the node dies. The next owner has the row from the log, nobody writes to it, and
/// the owner after that one has only the bucket.
#[test]
fn database_a_first_write_that_only_a_follower_has_outlives_openings_without_a_write() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let env = [
            ("CELLD_IDLE_EVICT_S", "600"),
            ("CELLD_LTX_PAGED_MIN_MB", "30"),
            ("CELLD_TTL_MS", "4000"),
        ];
        let first = Node::start(root, &s3, "first", &env).await;
        let second = Node::start(root, &s3, "second", &env).await;
        first.logs("fleet acks enabled").await;
        second.logs("fleet acks enabled").await;
        for node in [&first, &second] {
            let url = format!("http://{}/rebalance/pause", node.internal);
            node.client.post(url).send().await.unwrap();
        }
        let rooms = [
            ("small", 0),
            ("large", 12),
            ("facet-large", 6),
            ("paged", 40),
        ];
        let mut objects = Vec::new();
        for (room, megabytes) in rooms {
            let reply = first.ask(&format!("/{room}?put=1&fill={megabytes}")).await;
            // Either node can own it. The first one does from here on.
            second.evict(&reply).await;
            first.evict(&reply).await;
            objects.push((room, reply));
        }
        for (room, reply) in &objects {
            assert_eq!(first.ask(&format!("/{room}")).await.kept, [1]);
            // An opening without a write comes before the one with it.
            first.evict(reply).await;
            second.evict(reply).await;
            assert_eq!(first.ask(&format!("/{room}")).await.kept, [1]);
        }
        let is_row = |call: &Call| {
            let row = call.key.ends_with(".ltx") || call.key.ends_with(".ltxb");
            row && !call.is_read()
        };
        s3.take_calls();
        s3.misbehave(move |call| match is_row(call) {
            true => Fault::Slow(Duration::from_secs(100)),
            false => Fault::None,
        });
        for (room, _) in &objects {
            let started = Instant::now();
            assert_eq!(first.ask(&format!("/{room}?put=2")).await.kept, [1, 2]);
            let took = started.elapsed();
            assert!(took < Duration::from_secs(3), "{room}: {took:?}");
        }
        drop(first);
        s3.behave();
        for (room, reply) in &objects {
            let path = format!("/{room}");
            let started = Instant::now();
            let kept = loop {
                let (status, body) = second.get(&path).await;
                if status == 200 {
                    break serde_json::from_str::<Reply>(&body).unwrap().kept;
                }
                assert!(started.elapsed().as_secs() < 60, "{room}: {body}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            assert_eq!(kept, [1, 2], "{room}");
            let before = history(&s3, reply);
            for _ in 0..3 {
                second.evict(reply).await;
                assert_eq!(second.ask(&path).await.kept, [1, 2], "{room}");
            }
            second.evict(reply).await;
            assert_eq!(history(&s3, reply), before, "{room}");
        }
        second.stop().await;
        let third = Node::start(root, &s3, "third", &env).await;
        for (room, reply) in &objects {
            assert_eq!(third.ask(&format!("/{room}")).await.kept, [1, 2], "{room}");
            assert_eq!(third.ask(&format!("/{room}?put=3")).await.kept, [1, 2, 3]);
            third.evict(reply).await;
            assert_eq!(third.ask(&format!("/{room}")).await.kept, [1, 2, 3]);
        }
    });
}

/// The scan for alarms opens an object for an entry that nobody deleted. The alarm is long
/// gone, so nothing is written, and the entry goes all the same. An alarm that is set stays
/// known through openings without a write, and rings once.
#[test]
fn database_an_open_for_an_old_entry_deletes_it() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = deploy(root).await;
        let env = [
            ("CELLD_IDLE_EVICT_S", "1"),
            ("CELLD_WAKER_TICK_MS", "1000"),
            ("CELLD_ALARM_RESIDENT_MS", "1000"),
        ];
        let node = Node::start(root, &s3, "node", &env).await;
        let gone = node.ask("/gone?put=1&alarm=86400000").await;
        node.ask("/gone?alarm=none").await;
        node.all_sleep().await;
        let entries = |object: &Reply| {
            let mut keys = s3.keys("wake/entries/");
            keys.retain(|key| key.contains(&object.id));
            keys
        };
        let started = Instant::now();
        while !entries(&gone).is_empty() {
            assert!(started.elapsed().as_secs() < 30, "{:?}", entries(&gone));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let before = history(&s3, &gone);
        let id = celld_logic::wake::PublicationId {
            epoch: 1,
            sequence: 1,
        };
        let cell = format!("Room:{}", gone.id);
        let due = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        let due = due.as_millis() as i64 - 120_000;
        let key = celld_logic::wake::entry_key(due, &cell, id);
        let body = serde_json::json!({
            "format": 2, "cell": cell, "due_ms": due, "identity": id.to_string(),
        });
        let body = serde_json::to_vec(&body).unwrap();
        s3.open().put(&key, body).await.unwrap();
        let started = Instant::now();
        while !entries(&gone).is_empty() {
            assert!(started.elapsed().as_secs() < 60, "{:?}", entries(&gone));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node.all_sleep().await;
        assert_eq!(history(&s3, &gone), before);

        let armed = node.ask("/armed?put=1&alarm=40000").await;
        for _ in 0..4 {
            node.evict(&armed).await;
            assert_eq!(node.ask("/armed").await.kept, [1]);
            // The one of the epoch before goes a moment later.
            assert!(!entries(&armed).is_empty());
        }
        let started = Instant::now();
        while entries(&armed).len() != 1 {
            assert!(started.elapsed().as_secs() < 20, "{:?}", entries(&armed));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node.all_sleep().await;
        tokio::time::sleep(Duration::from_secs(41)).await;
        assert_eq!(node.ask("/armed").await.kept, [1, 7777]);
        node.all_sleep().await;
        assert_eq!(node.ask("/armed").await.kept, [1, 7777]);
    });
}
