// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A transaction that is large beside the memory of its node. In a pair it goes to the
//! bucket from the disk, part by part, and not to the follower. Whatever happens on the
//! way, the whole of it is there afterwards or nothing, and nothing that came later is
//! kept without it.

use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

use s3::{Call, Fault, S3};

const CONFIG: &str = r#"{
  "name":"large", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// `?put=<name>&mb=<n>` writes `n` rows of a megabyte in one statement, or one small row.
/// `?again` writes all rows anew.
/// The answer is what is kept: each name with its number of rows.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export default {
  fetch(request, env) {
    const [, room] = new URL(request.url).pathname.split("/");
    return room ? env.ROOM.getByName(room).fetch(request) : new Response("ok");
  },
};
export class Room extends DurableObject {
  async fetch(request) {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS kept (id INTEGER PRIMARY KEY, name TEXT, fill BLOB)");
    const params = new URL(request.url).searchParams;
    if (params.has("again")) sql.exec("UPDATE kept SET fill = randomblob(length(fill))");
    const name = params.get("put");
    if (name) {
      const rows = Number(params.get("mb") ?? 1);
      const size = params.has("mb") ? 1000000 : 10;
      sql.exec(`WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < ?)
                INSERT INTO kept (name, fill) SELECT ?, randomblob(?) FROM c`, rows, name, size);
    }
    const kept = sql.exec("SELECT name, count(*) AS n FROM kept GROUP BY name ORDER BY min(id)");
    const check = sql.exec("PRAGMA quick_check").toArray();
    if (Object.values(check[0])[0] !== "ok") return new Response("damaged", { status: 500 });
    return new Response(kept.toArray().map(({ name, n }) => `${name}:${n}`).join());
  }
}
"#;

type Log = Arc<Mutex<String>>;

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Log) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

struct Node {
    child: Child,
    address: String,
    log: Log,
    peak_kib: Arc<AtomicU64>,
    client: reqwest::Client,
}

/// The resident memory of a process, from the system and without a run of `ps`: on a busy
/// machine none had answered yet when a test took the size from before.
#[cfg(target_os = "macos")]
fn rss_kib(pid: u32) -> Option<u64> {
    // SAFETY: the kernel writes at most `size` bytes into the plain integers of `info`.
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as libc::c_int;
    let into = std::ptr::from_mut(&mut info).cast();
    let read = unsafe { libc::proc_pidinfo(pid as _, libc::PROC_PIDTASKINFO, 0, into, size) };
    (read == size).then_some(info.pti_resident_size >> 10)
}

#[cfg(not(target_os = "macos"))]
fn rss_kib(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    line.trim_end_matches("kB").trim().parse().ok()
}

impl Node {
    async fn start(root: &Path, s3: &S3, name: &str, env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", s3::BUCKET])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .envs(s3.env())
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Log::default();
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let peak_kib = Arc::new(AtomicU64::new(0));
        let (pid, peak) = (child.id().unwrap(), peak_kib.clone());
        std::thread::spawn(move || {
            while let Some(kib) = rss_kib(pid) {
                peak.fetch_max(kib, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let timeout = Duration::from_secs(60);
        let client = reqwest::Client::builder().no_proxy().timeout(timeout);
        let mut node = Self {
            child,
            address: String::new(),
            log,
            peak_kib,
            client: client.build().unwrap(),
        };
        node.wait_for("celld listening on ").await;
        let log = node.log();
        let mut lines = log.lines();
        let line = lines.find_map(|line| line.strip_prefix("celld listening on "));
        node.address = line.unwrap().split_whitespace().next().unwrap().into();
        node
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    async fn wait_for(&self, text: &str) {
        let started = Instant::now();
        while !self.log.lock().unwrap().contains(text) {
            let log = self.log();
            assert!(started.elapsed().as_secs() < 90, "no {text:?} in\n{log}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The body of a 200, or nothing.
    async fn get(&self, path: &str) -> Option<String> {
        let request = self.client.get(format!("http://{}{path}", self.address));
        let response = request.send().await.ok()?;
        let ok = response.status().is_success();
        response.text().await.ok().filter(|_| ok)
    }

    /// What the object keeps, from a node that may have to take it over first.
    async fn kept(&self, room: &str) -> String {
        let started = Instant::now();
        loop {
            if let Some(kept) = self.get(&format!("/{room}")).await {
                return kept;
            }
            let log = self.log();
            assert!(started.elapsed().as_secs() < 90, "{room}:\n{log}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.id().unwrap().to_string();
        let sent = std::process::Command::new("kill")
            .args([signal, &pid])
            .status();
        assert!(sent.unwrap().success());
    }
}

/// The deploy library runs in this process and takes one host runtime.
fn run(test: impl std::future::Future<Output = ()>) {
    static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        celld::asyncrt::set_host_handle(runtime.handle().clone());
        runtime
    });
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(300), test).await })
        .expect("the test timed out");
}

struct Pair {
    root: tempfile::TempDir,
    s3: S3,
    first: Node,
    second: Node,
}

impl Pair {
    async fn start(env: &[(&str, &str)]) -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("wrangler.json"), CONFIG).unwrap();
        std::fs::write(root.path().join("index.js"), WORKER).unwrap();
        let s3 = S3::serve().await;
        let bucket = s3.open();
        let built = deploy::build(&deploy::Options {
            config: Some(root.path().to_owned()),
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
        let (first, second) = tokio::join!(
            Node::start(root.path(), &s3, "first", env),
            Node::start(root.path(), &s3, "second", env)
        );
        if !env.contains(&BUCKET_ONLY) {
            first.wait_for("fleet acks enabled").await;
        }
        assert_eq!(first.get("/room?put=a").await.unwrap(), "a:1");
        Pair {
            root,
            s3,
            first,
            second,
        }
    }

    /// End the first node like the kernel does, and ask the other one what is kept.
    async fn after_a_kill(mut self) -> String {
        self.first.child.kill().await.unwrap();
        self.s3.behave();
        let kept = self.second.kept("room").await;
        let log = self.second.log();
        // A row whose predecessor nobody has would be set aside.
        assert!(!log.contains("has no row after"), "{log}");
        assert_eq!(self.s3.keys("log/").iter().filter(is_loss).count(), 0);
        kept
    }

    /// Wait until the bucket got as many requests of this kind for a row.
    async fn wait_for_calls(&self, op: &str, count: usize) {
        let started = Instant::now();
        let mut seen = 0;
        while seen < count {
            let calls = self.s3.take_calls();
            seen += calls
                .iter()
                .filter(|call| call.op == op && is_row(call))
                .count();
            let log = self.first.log();
            assert!(started.elapsed().as_secs() < 60, "{seen} {op}:\n{log}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

fn is_loss(key: &&String) -> bool {
    key.ends_with("loss.json")
}

/// A row of an object, and not a bundle of many.
fn is_row(call: &Call) -> bool {
    call.key.starts_with("cells/")
}

/// The first write of an epoch is a large one: of a database that begins with an image, and
/// of one that goes on with its chain after a marker. What counts the new pages of a large
/// write and what sees the first commit look at the same WAL. `CELLD_LARGE_MB=400` for more.
#[test]
fn a_large_first_write_of_an_opened_object_stays() {
    run(async {
        let mb = std::env::var("CELLD_LARGE_MB").unwrap_or("64".into());
        let pair = Pair::start(&[("CELLD_IDLE_EVICT_S", "1")]).await;
        let other = pair.first.get("/other?put=x&mb=6").await;
        assert_eq!(other.as_deref(), Some("x:6"));
        let asleep = async |count: usize| {
            let started = Instant::now();
            loop {
                let (first, second) = (pair.first.log(), pair.second.log());
                let slept = |log: &str| log.matches("artifact=Unwritten").count();
                if slept(&first) + slept(&second) >= count {
                    return;
                }
                assert!(started.elapsed().as_secs() < 60, "{first}\n{second}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::sleep(Duration::from_secs(3)).await;
        for round in 1..=2 {
            assert_eq!(pair.first.kept("room").await, "a:1");
            assert_eq!(pair.first.kept("other").await, "x:6");
            asleep(2 * round).await;
        }
        for (room, before) in [("room", "a:1"), ("other", "x:6")] {
            assert_eq!(pair.first.kept(room).await, before);
            let started = Instant::now();
            let kept = pair.first.get(&format!("/{room}?put=b&mb={mb}")).await;
            let took = started.elapsed();
            let log = pair.first.log();
            assert_eq!(kept, Some(format!("{before},b:{mb}")), "{room}: {log}");
            eprintln!("{room}: a first write of {mb} MB took {took:?}");
        }
        let expected = [format!("a:1,b:{mb}"), format!("x:6,b:{mb}")];
        let Pair {
            root: _root,
            s3,
            mut first,
            second,
        } = pair;
        first.child.kill().await.unwrap();
        assert_eq!(second.kept("room").await, expected[0]);
        assert_eq!(second.kept("other").await, expected[1]);
        assert_eq!(s3.keys("log/").iter().filter(is_loss).count(), 0);
    });
}

/// Neither node holds the transaction, not even once.
#[test]
fn a_large_transaction_takes_no_memory_of_its_size() {
    run(async {
        let pair = Pair::start(&[]).await;
        assert_eq!(pair.first.get("/room?put=b&mb=1").await.unwrap(), "a:1,b:1");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let peak = |node: &Node| node.peak_kib.load(Ordering::SeqCst) / 1024;
        let before = (peak(&pair.first), peak(&pair.second));
        let kept = pair.first.get("/room?put=c&mb=96").await;
        assert_eq!(
            kept.as_deref(),
            Some("a:1,b:1,c:96"),
            "{}",
            pair.first.log()
        );
        let after = (peak(&pair.first), peak(&pair.second));
        assert!(after.0 < before.0 + 72, "{before:?} {after:?}");
        assert!(after.1 < before.1 + 48, "{before:?} {after:?}");
        assert_eq!(pair.after_a_kill().await, "a:1,b:1,c:96");
    });
}

/// The later write is small, so its row could go to the follower at once. It would be
/// proven there while the row before it is nowhere.
#[test]
fn a_small_write_behind_a_large_one_waits_for_it() {
    run(async {
        let pair = Pair::start(&[]).await;
        // One part is held up for longer than the test looks.
        pair.s3.misbehave(|call| match call.op {
            "PART" if is_row(call) => Fault::Slow(Duration::from_secs(4)),
            _ => Fault::None,
        });
        let large = pair.first.get("/room?put=b&mb=20");
        let small = async {
            pair.wait_for_calls("BEGIN", 1).await;
            // Another object is not held up.
            let started = Instant::now();
            assert_eq!(pair.first.get("/other?put=x").await.unwrap(), "x:1");
            assert!(started.elapsed() < Duration::from_secs(2));
            let small = pair.first.get("/room?put=c");
            assert!(tokio::time::timeout(Duration::from_secs(1), small)
                .await
                .is_err());
        };
        celld::asyncrt::select! {
            kept = large => panic!("answered before the bucket had it: {kept:?}"),
            () = small => {}
        }
        assert_eq!(pair.after_a_kill().await, "a:1");
    });
}

/// The open database of the only object of a node that keeps large rows.
fn database_with_large_rows(node: &Path) -> rusqlite::Connection {
    let cells = std::fs::read_dir(node).unwrap();
    let mut databases = cells.filter_map(|cell| {
        let path = cell.unwrap().path().join("ltx/e1/db.sqlite");
        let connection = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        );
        let connection = connection.ok()?;
        let large = "SELECT count(*) FROM kept WHERE length(fill) > 100000";
        let large: i64 = connection.query_row(large, [], |row| row.get(0)).ok()?;
        (large > 0).then_some(connection)
    });
    databases.next().expect("no object has large rows")
}

/// A read of another connection, as an export is one, keeps the WAL of its object long. Each capture then wants to end
/// the WAL, which it cannot, and it does not wait for the read: neither the object nor
/// another one of the node writes slower for that.
#[test]
fn an_open_read_holds_no_write_up() {
    run(async {
        let pair = Pair::start(&[]).await;
        let first = &pair.first;
        let slowest = async |room: &str| {
            let mut slowest = Duration::ZERO;
            for _ in 0..12 {
                let started = Instant::now();
                first.get(&format!("/{room}?put=x")).await.unwrap();
                slowest = slowest.max(started.elapsed());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            slowest
        };
        first.get("/room?put=b&mb=3").await.unwrap();
        first.get("/other?put=b").await.unwrap();
        let before = tokio::join!(slowest("room"), slowest("other"));
        let read = database_with_large_rows(&pair.root.path().join("first"));
        read.execute_batch("BEGIN; SELECT count(*) FROM kept;")
            .unwrap();
        for _ in 0..4 {
            first.get("/room?again").await.unwrap();
        }
        let beside = tokio::join!(slowest("room"), slowest("other"));
        read.execute_batch("COMMIT").unwrap();
        let limit = Duration::from_millis(700);
        assert!(
            beside.0.max(beside.1) < limit,
            "before the read {before:?}, beside it {beside:?}"
        );
        // The WAL ends behind the read, and nothing is slow then either.
        let after = tokio::join!(slowest("room"), slowest("other"));
        assert!(after.0.max(after.1) < limit, "{after:?}");
    });
}

/// The first node ends at each step of the upload. No answer went out, so the object may
/// have the transaction or not, but not a part of it.
#[test]
fn a_kill_in_the_middle_leaves_all_or_nothing() {
    run(async {
        let steps = [("PART", 1), ("PART", 2), ("COMPLETE", 1)].map(|(op, count)| async move {
            let pair = Pair::start(&[]).await;
            pair.s3.misbehave(move |call| match call.op == op {
                true if is_row(call) => Fault::Slow(Duration::from_secs(3)),
                _ => Fault::None,
            });
            celld::asyncrt::select! {
                kept = pair.first.get("/room?put=b&mb=20") => panic!("{op}: {kept:?}"),
                () = pair.wait_for_calls(op, count) => {}
            }
            let kept = pair.after_a_kill().await;
            // The store carries the completion out, though nobody hears of it.
            let whole = op == "COMPLETE";
            assert_eq!(kept, if whole { "a:1,b:20" } else { "a:1" }, "{op} {count}");
        });
        futures_util::future::join_all(steps).await;
    });
}

/// The bucket has the object, and the node takes the upload for failed. It uploads again
/// and answers, and the row that is there twice is kept once.
#[test]
fn a_lost_answer_of_the_completion_is_no_loss() {
    run(async {
        let pair = Pair::start(&[]).await;
        // As often as one request is tried.
        let lost = Arc::new(AtomicU64::new(0));
        let count = lost.clone();
        pair.s3.misbehave(move |call| match call.op {
            "COMPLETE" if is_row(call) && count.fetch_add(1, Ordering::SeqCst) == 0 => Fault::Lose,
            _ => Fault::None,
        });
        let kept = pair.first.get("/room?put=b&mb=20").await;
        assert_eq!(kept.as_deref(), Some("a:1,b:20"), "{}", pair.first.log());
        assert!(lost.load(Ordering::SeqCst) > 1, "it completed at once");
        assert_eq!(pair.first.get("/room?put=c").await.unwrap(), "a:1,b:20,c:1");
        assert_eq!(pair.after_a_kill().await, "a:1,b:20,c:1");
    });
}

/// A budget of three seconds, and four for every other operation of the core.
const SHORT: [(&str, &str); 2] = [
    ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "3"),
    ("CELLD_OPERATION_DEADLINE_MS", "4000"),
];

/// No follower takes the transaction when the bucket refuses it.
const BUCKET_ONLY: (&str, &str) = ("CELLD_DURABILITY", "bucket");

/// Each part comes well within the budget, and all of them together do not.
#[test]
fn an_upload_that_moves_is_waited_for() {
    run(async {
        let pair = Pair::start(&SHORT).await;
        pair.s3.misbehave(|call| match call.op {
            "PART" if is_row(call) => Fault::Slow(Duration::from_millis(1_200)),
            _ => Fault::None,
        });
        let started = Instant::now();
        let kept = pair.first.get("/room?put=b&mb=64").await;
        let log = pair.first.log();
        assert_eq!(kept.as_deref(), Some("a:1,b:64"), "{log}");
        assert!(
            started.elapsed() > Duration::from_secs(6),
            "it was not slow"
        );
        assert_eq!(pair.after_a_kill().await, "a:1,b:64");
    });
}

/// The bucket takes a part and then answers no more, or takes the first part again and
/// again and never the next one. Neither is progress, and the write fails in time.
#[test]
fn an_upload_that_stands_still_fails_in_time() {
    run(async {
        let hang = Fault::Slow(Duration::from_secs(100));
        let tries = [hang, Fault::Refuse].map(|fault| async move {
            let pair = Pair::start(&[SHORT[0], SHORT[1], BUCKET_ONLY]).await;
            pair.s3.misbehave(move |call| match call.op {
                "PART" if is_row(call) && call.part != 1 => fault,
                _ => Fault::None,
            });
            let started = Instant::now();
            let kept = pair.first.get("/room?put=b&mb=40").await;
            let took = started.elapsed();
            assert_eq!(kept, None, "{fault:?}");
            // The statement, the budget, and room for a busy machine.
            let log = pair.first.log();
            assert!(took < Duration::from_secs(12), "{fault:?} {took:?}\n{log}");
            assert_eq!(pair.after_a_kill().await, "a:1");
        });
        futures_util::future::join_all(tries).await;
    });
}

/// The bucket takes nothing, and the object goes on writing. Each of these writes has a
/// capture of its own, and none of them gives the first one more time.
#[test]
fn later_writes_give_an_unproven_one_no_time() {
    run(async {
        let pair = Pair::start(&[SHORT[0], SHORT[1], BUCKET_ONLY]).await;
        pair.s3.misbehave(|call| match is_row(call) {
            true => Fault::Refuse,
            false => Fault::None,
        });
        let started = Instant::now();
        let first = pair.first.get("/room?put=b");
        let later = async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let write = pair
                    .first
                    .client
                    .get(format!("http://{}/room?put=later", pair.first.address));
                tokio::spawn(write.send());
            }
        };
        let first =
            celld::asyncrt::select! { first = first => first, () = later => unreachable!() };
        assert_eq!(first, None);
        let took = started.elapsed();
        assert!(
            took < Duration::from_secs(8),
            "{took:?}\n{}",
            pair.first.log()
        );
    });
}

/// The node is told to stop while the upload runs. What it answered with a success is
/// kept, it ends in time, and it leaves no upload that the store would bill for.
#[test]
fn a_stop_in_the_middle_keeps_what_was_answered() {
    run(async {
        let mut pair = Pair::start(&[("CELLD_SHUTDOWN_TOTAL_MS", "20000")]).await;
        pair.s3.misbehave(|call| match call.op {
            "PART" if is_row(call) => Fault::Slow(Duration::from_secs(2)),
            _ => Fault::None,
        });
        let (answer, ()) = tokio::join!(pair.first.get("/room?put=b&mb=40"), async {
            pair.wait_for_calls("PART", 1).await;
            pair.first.signal("-TERM");
        });
        let ended = tokio::time::timeout(Duration::from_secs(25), pair.first.child.wait()).await;
        assert!(ended.is_ok(), "{}", pair.first.log());
        pair.s3.behave();
        let kept = pair.second.kept("room").await;
        assert!(kept == "a:1" || kept == "a:1,b:40", "{kept}");
        if answer.is_some() {
            assert_eq!(kept, "a:1,b:40", "{}", pair.first.log());
        }
        assert_eq!(pair.s3.open_uploads(), 0, "{}", pair.first.log());
    });
}

/// While the bucket takes no row, one that fits into the memory goes to the follower as
/// before, so that an outage refuses nothing that it did not refuse before.
#[test]
fn an_outage_leaves_the_large_transaction_to_the_follower() {
    run(async {
        let pair = Pair::start(&[]).await;
        pair.s3.misbehave(|call| match call.op {
            "PUT" | "BEGIN" | "PART" if call.key.contains("ltx") => Fault::Refuse,
            _ => Fault::None,
        });
        // From the next flush on the node knows.
        assert_eq!(pair.first.get("/room?put=b").await.unwrap(), "a:1,b:1");
        pair.first.wait_for("bundle put failed").await;
        let kept = pair.first.get("/room?put=c&mb=8").await;
        let log = pair.first.log();
        assert_eq!(kept.as_deref(), Some("a:1,b:1,c:8"), "{log}");
        let kept = pair.first.get("/room?put=d").await;
        assert_eq!(kept.as_deref(), Some("a:1,b:1,c:8,d:1"));
        assert_eq!(pair.after_a_kill().await, "a:1,b:1,c:8,d:1");
    });
}

/// 0 is the way of before: the follower proves the transaction.
#[test]
fn zero_turns_it_off() {
    run(async {
        let pair = Pair::start(&[("CELLD_LOG_DIRECT_MB", "0")]).await;
        pair.s3.take_calls();
        assert_eq!(pair.first.get("/room?put=b&mb=8").await.unwrap(), "a:1,b:8");
        let calls = pair.s3.take_calls();
        let parts = calls.iter().any(|call| call.op == "PART" && is_row(call));
        assert!(!parts, "{calls:?}");
        assert!(pair.root.path().exists());
    });
}
