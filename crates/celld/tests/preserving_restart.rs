// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A restart that keeps the objects on the disk (`/shutdown?handoff=preserve`), while
//! one of them is still being loaded from the bucket.

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3_of_database;

use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use s3_of_database::{Fault, BUCKET, S3};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const WORKER: &str = r#"
export default {
  fetch(request, env) { return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request); }
};
export class Room {
  constructor(state) { this.sql = state.storage.sql; }
  async fetch(request) {
    const params = new URL(request.url).searchParams;
    this.sql.exec("CREATE TABLE IF NOT EXISTS said (what TEXT, fill BLOB)");
    for (let fill = Number(params.get("fill")); fill > 0; fill--) {
      this.sql.exec("INSERT INTO said VALUES ('x', randomblob(1000000))");
    }
    if (params.has("say")) this.sql.exec("INSERT INTO said VALUES (?, NULL)", params.get("say"));
    const rows = this.sql.exec("SELECT what, length(fill) FROM said ORDER BY rowid").raw();
    return new Response([...rows].map(([what]) => what).join());
  }
}
"#;

const CONFIG: &str = r#"{
  "name":"rooms", "main":"index.js", "no_bundle":true, "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

async fn deploy(root: &Path, s3: &S3) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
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
    let bucket = s3.open();
    celld::wake_format::ensure_ready(&bucket).await.unwrap();
    deploy::write(&bucket, &built).await.unwrap();
}

struct Node {
    child: Child,
    public: String,
    internal: String,
    log: Arc<Mutex<String>>,
}

impl Node {
    async fn start(root: &Path, s3: &S3, env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", BUCKET])
            .args(["--listen", "127.0.0.1:0"])
            .args(["--internal-listen", "127.0.0.1:0"])
            .env_clear()
            .envs(s3.env())
            .env("CELLD_WATCH", root.join("node"))
            .env("CELLD_NODE", "node")
            .env("RUST_LOG", "info")
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        let out = BufReader::new(child.stdout.take().unwrap());
        let err = BufReader::new(child.stderr.take().unwrap());
        keep(out, log.clone());
        keep(err, log.clone());
        let mut node = Self {
            child,
            public: String::new(),
            internal: String::new(),
            log,
        };
        node.wait_for("celld internal listening on ").await;
        node.wait_for("celld listening on ").await;
        let log = node.log();
        let address = |what: &str| {
            let line = log.lines().find_map(|line| line.strip_prefix(what));
            line.unwrap().split_whitespace().next().unwrap().to_owned()
        };
        node.public = address("celld listening on ");
        node.internal = address("celld internal listening on ");
        node
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    async fn wait_for(&self, what: &str) {
        let started = Instant::now();
        while !self.log().contains(what) {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn stop(mut self) {
        let pid = self.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        self.child.wait().await.unwrap();
    }

    async fn say(&self, query: &str) -> (u16, String) {
        let url = format!("http://{}/{query}", self.public);
        let answer = reqwest::get(url).await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    }
}

fn keep(
    output: BufReader<impl tokio::io::AsyncRead + Send + Unpin + 'static>,
    log: Arc<Mutex<String>>,
) {
    tokio::spawn(async move {
        let mut lines = output.lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

/// Whether the next process finds a database that it could open in place.
fn has_a_database(root: &Path) -> bool {
    root.join("node").read_dir().unwrap().any(|cell| {
        let epochs = cell.unwrap().path().join("ltx").read_dir();
        (epochs.into_iter().flatten()).any(|epoch| epoch.unwrap().path().join("db.sqlite").exists())
    })
}

/// The stop cancels the load of a database, and nobody waits for the task that does it.
/// It can open its file after the stop has certified the files on the disk. The file of a
/// large database is mostly holes then. The next process took it for the whole one,
/// and wrote pages of it to the bucket.
#[test]
fn a_database_that_was_still_loading_is_not_opened_in_place() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let s3 = S3::serve().await;
        deploy(root, &s3).await;
        // Every database is a large one.
        let env = [("CELLD_LTX_PAGED_MIN_MB", "1")];
        let first = Node::start(root, &s3, &env).await;
        let mut rows = "x,x,x,a".to_string();
        assert_eq!(first.say("?fill=3&say=a").await, (200, rows.clone()));
        first.stop().await;

        let mut late = 0;
        // Which of these the end of the stop meets depends on the machine.
        for ms in [15, 45, 65, 95, 130].into_iter().cycle().take(20) {
            std::fs::remove_dir_all(root.join("node")).unwrap();
            let mut second = Node::start(root, &s3, &env).await;
            let held = Arc::new(AtomicUsize::new(0));
            let count = held.clone();
            s3.misbehave(move |call| {
                if call.op != "GET" || !call.key.contains("/ltx/") {
                    return Fault::None;
                }
                count.fetch_add(1, Ordering::SeqCst);
                Fault::Hold
            });
            let cold = tokio::spawn(reqwest::get(format!("http://{}/", second.public)));
            while held.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let url = format!("http://{}/shutdown?handoff=preserve", second.internal);
            let answer = reqwest::Client::new().post(url).send().await.unwrap();
            assert!(answer.status().is_success());
            tokio::time::sleep(Duration::from_millis(ms)).await;
            s3.behave();
            second.child.wait().await.unwrap();
            assert_eq!(cold.await.unwrap().unwrap().status(), 500);
            let certified = root.join("node/.clean-reload.json").exists();
            assert!(certified, "{}", second.log());

            let is_late = has_a_database(root);
            late += usize::from(is_late);
            let third = Node::start(root, &s3, &env).await;
            rows += ",b";
            assert_eq!(third.say("?say=b").await, (200, rows.clone()), "{ms} ms");
            third.stop().await;
            if late == 2 {
                break;
            }
        }
        assert!(
            late > 0,
            "no load ended between the certificate and the exit"
        );
        // The bucket has it whole.
        std::fs::remove_dir_all(root.join("node")).unwrap();
        let last = Node::start(root, &s3, &env).await;
        assert_eq!(last.say("").await, (200, rows));
    });
}

/// The library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    let limit = Duration::from_secs(240);
    RUNTIME
        .block_on(async { tokio::time::timeout(limit, test).await })
        .expect("the test timed out");
}

/// A version before this one wrote no list of the databases. Then nothing is certified,
/// and the next process recovers as after a crash.
#[test]
fn a_certificate_without_its_databases_is_none() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let marker = root.path().join(".clean-reload.json");
        std::fs::write(&marker, r#"{"node":"node","generation":"g1"}"#).unwrap();
        assert_eq!(celld::runtime::take_clean_reload(root.path(), "node"), None);
        assert!(!marker.exists());

        let cells = std::collections::BTreeSet::from([("Room:a".to_string(), 2)]);
        let write = || {
            let cells = cells.clone();
            celld::runtime::write_clean_reload_marker(root.path(), "node", "g2", cells).unwrap();
        };
        write();
        let reload = celld::runtime::take_clean_reload(root.path(), "node").unwrap();
        assert_eq!(
            (reload.generation.as_str(), reload.cells),
            ("g2", cells.clone())
        );
        assert_eq!(celld::runtime::take_clean_reload(root.path(), "node"), None);
        write();
        assert_eq!(
            celld::runtime::take_clean_reload(root.path(), "other"),
            None
        );
    });
}
