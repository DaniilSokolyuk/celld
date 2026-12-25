// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A broker with messages that it cannot hand on rests. Each turn of it writes its
//! database and the index of the alarms to the bucket, a hundred times a second
//! where nothing holds it back.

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
  "name":"broker", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[CONSUMERS]
  }
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const job = new URL(request.url).pathname.slice(1);
    if (job) await env.JOBS.send(job);
    return new Response("sent");
  },
  async queue(batch) {
    for (const { body, attempts } of batch.messages) {
      console.log(`got ${body} from ${batch.queue} attempt ${attempts}.`);
      if (body === "fails" && batch.queue === "jobs") throw new Error("told to fail");
      const ms = attempts > 1 ? 0 : { cut: 60000, long: 3000 }[body] ?? 0;
      await new Promise((resolve) => setTimeout(resolve, ms));
      console.log(`done ${body}`);
    }
  },
};
"#;

/// The local bucket, whose objects are the rows of one SQLite table.
struct Store(PathBuf);

impl Store {
    fn with<T>(&self, work: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        let db = rusqlite::Connection::open(&self.0).unwrap();
        db.busy_timeout(Duration::from_secs(20)).unwrap();
        work(&db).unwrap()
    }

    /// How many objects were written so far.
    fn writes(&self) -> i64 {
        self.with(|db| {
            let sql = "SELECT next_etag FROM store_sequence";
            db.query_row(sql, [], |row| row.get(0))
        })
    }

    async fn writes_in(&self, seconds: u64) -> i64 {
        let before = self.writes();
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        self.writes() - before
    }
}

async fn deploy(root: &Path, consumers: &str) -> Store {
    let config = CONFIG.replace("CONSUMERS", consumers);
    std::fs::write(root.join("wrangler.json"), config).unwrap();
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
    async fn start(root: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join("node"))
            .env("CELLD_NODE", "node")
            .env("RUST_LOG", "info")
            .env("CELLD_MAX_RSS_MB", "0")
            .env("CELLD_DEPLOY_POLL_S", "1")
            // A lease takes both of them and a second more.
            .env("CELLD_HANDLER_BUDGET_S", "4")
            .env("CELLD_OPERATION_DEADLINE_MS", "3000")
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
            let listening = (log.lines()).find_map(|line| line.strip_prefix("celld listening on "));
            if let Some(line) = listening {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let node = Self {
            child,
            address,
            log,
        };
        while node.get("/.well-known/celld/health").await != Some(200) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node
    }

    async fn get(&self, path: &str) -> Option<u16> {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{}{path}", self.address);
        let answer = client.get(url).send().await.ok()?;
        Some(answer.status().as_u16())
    }

    fn logged(&self, text: &str) -> usize {
        self.log.lock().unwrap().matches(text).count()
    }

    async fn wait_for(&self, text: &str, count: usize) {
        let started = Instant::now();
        while self.logged(text) < count {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "no {text:?}\n{}",
                self.log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Stop the node as an orchestrator does.
    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }
}

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(180), test).await })
        .expect("the queue test timed out");
}

const JOBS: &str = r#"{"queue":"jobs","max_batch_size":1,"max_batch_timeout":0}"#;

/// The leases and the ten seconds of a node that has nothing to do write about
/// twenty objects.
const RESTS: i64 = 60;

/// A deployment takes the consumer away while it has two messages. It finishes one
/// of them, which is done then, and its budget cuts it in the other one. That one
/// waits for the next consumer, as does one that was sent meanwhile.
#[test]
fn a_queue_without_a_consumer_rests_until_it_gets_one() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let store = deploy(root.path(), JOBS).await;
        let node = Node::start(root.path()).await;
        for job in ["long", "cut"] {
            assert_eq!(node.get(&format!("/{job}")).await, Some(200));
            node.wait_for(&format!("got {job} from jobs attempt 1."), 1)
                .await;
        }
        deploy(root.path(), "").await;
        node.wait_for("deployment_adopted", 1).await;
        node.wait_for("Queue dispatch failed", 1).await;
        assert_eq!(node.logged("done long"), 1);
        assert_eq!(node.get("/later").await, Some(200));
        // The lease of the message that was cut ends.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let writes = store.writes_in(10).await;
        assert!(writes < RESTS, "{writes} objects in ten seconds");

        deploy(root.path(), JOBS).await;
        node.wait_for("got cut from jobs attempt 2.", 1).await;
        node.wait_for("done later", 1).await;
        assert_eq!(node.logged("got long"), 1, "{}", node.log.lock().unwrap());

        // Nobody runs when the next consumer comes.
        deploy(root.path(), "").await;
        node.wait_for("deployment_adopted", 3).await;
        assert_eq!(node.get("/last").await, Some(200));
        node.stop().await;
        deploy(root.path(), JOBS).await;
        let node = Node::start(root.path()).await;
        node.wait_for("done last", 1).await;
    });
}

/// The dead-letter queue does not answer for a while.
#[test]
fn a_transfer_that_fails_waits_before_the_next_try() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let jobs = r#"{"queue":"jobs","max_batch_timeout":0,"max_retries":0,
                       "dead_letter_queue":"dead"}, {"queue":"dead","max_batch_timeout":0}"#;
        let store = deploy(root.path(), jobs).await;
        let node = Node::start(root.path()).await;
        let refuse = format!(
            "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%{}%'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
            celld::js::queue_cell_scope("dead")
        );
        store.with(|db| db.execute_batch(&refuse));
        assert_eq!(node.get("/fails").await, Some(200));
        node.wait_for("got fails from jobs attempt 1.", 1).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        let writes = store.writes_in(15).await;
        let tries = node.logged("Queue DLQ transfer");
        eprintln!("{writes} objects in 15 seconds, {tries} tries");
        assert!((1..8).contains(&tries), "{tries} tries");
        assert!(writes < RESTS, "{writes} objects in 15 seconds");

        store.with(|db| db.execute_batch("DROP TRIGGER refuse"));
        node.wait_for("got fails from dead attempt 1.", 1).await;
        assert_eq!(node.logged("got fails"), 2);
    });
}
