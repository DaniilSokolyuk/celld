// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A long SQL statement of one D1 database, and who waits for it.
//!
//! All cells of an application are in shared isolates, and a statement holds the thread of
//! its own. `start_beside_long_statement.rs` has the cells that are not in memory yet, and
//! `stop_under_sql.rs` the node that leaves.

use std::process::Stdio;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

/// The most databases that may wait for a long statement of another one, when a node has
/// many of them.
const NEIGHBOURS: usize = 3;
const DATABASES: usize = 40;
const LIMIT: Duration = Duration::from_secs(6);

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const COUNTED = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?) ";
export class Room extends DurableObject {
  look() { return this.ctx.storage.sql.exec("SELECT 1 AS one").one().one; }
}
export default { async fetch(request, env) {
  const [, what, n] = new URL(request.url).pathname.split("/");
  const db = env["D" + n];
  try {
    if (what === "room") return Response.json(await env.ROOM.getByName(n).look());
    if (what === "make") await db.exec("CREATE TABLE IF NOT EXISTS t (x)");
    if (what === "one") await db.prepare("INSERT INTO t VALUES ('one')").run();
    // Neither ends before the limit of a statement.
    if (what === "long") await db.prepare(COUNTED + "SELECT count(*) FROM c").bind(1e15).run();
    if (what === "fill") await db.batch([
      db.prepare("INSERT INTO t VALUES ('batch')"),
      db.prepare(COUNTED + "INSERT INTO t SELECT x FROM c").bind(1e15)]);
    if (what === "some") await db.prepare(COUNTED + "INSERT INTO t SELECT x FROM c").bind(1e6).run();
    if (what === "short") return Response.json(await db.prepare("SELECT 1 AS one").first("one"));
    return Response.json(await db.prepare("SELECT count(*) AS n FROM t").first("n"));
  } catch (error) { return new Response(error.message, { status: 500 }); }
} };
"#;

struct Fleet {
    root: tempfile::TempDir,
    s3: s3::S3,
    http: reqwest::Client,
}

struct Node {
    process: Child,
    public: String,
    internal: String,
}

impl Fleet {
    async fn deployed() -> Self {
        let fleet = Self {
            root: tempfile::tempdir().unwrap(),
            s3: s3::S3::serve().await,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
        };
        let databases: Vec<_> = (0..DATABASES)
            .map(|n| {
                serde_json::json!({
                    "binding": format!("D{n}"),
                    "database_name": format!("d{n}"),
                    "database_id": format!("d{n}"),
                })
            })
            .collect();
        let config = serde_json::json!({
            "name": "beside", "main": "index.js", "no_bundle": true,
            "compatibility_date": "2026-01-01",
            "d1_databases": databases,
            "durable_objects": {"bindings": [{"name": "ROOM", "class_name": "Room"}]},
            "migrations": [{"tag": "v1", "new_sqlite_classes": ["Room"]}],
        });
        std::fs::write(fleet.root.path().join("wrangler.json"), config.to_string()).unwrap();
        std::fs::write(fleet.root.path().join("index.js"), WORKER).unwrap();
        let deployed = fleet.command("cli", &["deploy", "."]).output().await;
        let deployed = deployed.unwrap();
        let stderr = String::from_utf8_lossy(&deployed.stderr);
        assert!(deployed.status.success(), "{stderr}");
        fleet
    }

    fn command(&self, name: &str, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command
            .current_dir(self.root.path())
            .args(args)
            .args(["--bucket", s3::BUCKET])
            .env_clear()
            .env("CELLD_WATCH", self.root.path().join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_MAX_RSS_MB", "0")
            .env(
                "CELLD_SQL_STATEMENT_TIMEOUT_MS",
                LIMIT.as_millis().to_string(),
            )
            .env("RUST_LOG", "error")
            .envs(self.s3.env())
            .kill_on_drop(true);
        command
    }

    async fn node(&self, name: &str, env: &[(&str, &str)]) -> Node {
        let mut command = self.command(name, &["--no-control-plane"]);
        command
            .envs(env.iter().copied())
            .args(["--listen", "127.0.0.1:0"])
            .stdout(Stdio::piped());
        let mut process = command.spawn().unwrap();
        let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
        let listens = async {
            let (mut public, mut internal) = (None, None);
            while public.is_none() || internal.is_none() {
                let line = lines.next_line().await.unwrap().expect("the node exited");
                let address = |prefix| {
                    let rest: Option<&str> = line.strip_prefix(prefix);
                    rest.map(|rest| rest.split_whitespace().next().unwrap().to_owned())
                };
                public = public.or(address("celld listening on "));
                internal = internal.or(address("celld internal listening on "));
            }
            (public.unwrap(), internal.unwrap())
        };
        let listens = tokio::time::timeout(Duration::from_secs(60), listens).await;
        let (public, internal) = listens.expect("no node");
        let url = |address: String| match address.starts_with("http") {
            true => address,
            false => format!("http://{address}"),
        };
        Node {
            process,
            public: url(public),
            internal: url(internal),
        }
    }

    /// The answer, and how long it took.
    async fn get(&self, node: &Node, path: &str) -> (u16, String, Duration) {
        let asked = Instant::now();
        let answer = self.http.get(format!("{}{path}", node.public)).send();
        let answer = answer.await.unwrap();
        let status = answer.status().as_u16();
        (status, answer.text().await.unwrap(), asked.elapsed())
    }

    async fn ok(&self, node: &Node, path: &str) -> String {
        let (status, body, _) = self.get(node, path).await;
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    /// A request that goes on while the test does other things.
    async fn begin(
        &self,
        node: &Node,
        path: &str,
    ) -> tokio::task::JoinHandle<Option<(u16, String)>> {
        let request = self.http.get(format!("{}{path}", node.public));
        let task = tokio::spawn(async move {
            let answer = request.send().await.ok()?;
            let status = answer.status().as_u16();
            Some((status, answer.text().await.ok()?))
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!task.is_finished(), "{path} is over already");
        task
    }

    /// Those of `paths` that wait for longer than a second.
    async fn late(&self, node: &Node, paths: &[String]) -> Vec<(String, Duration)> {
        let answers = paths.iter().map(|path| async move {
            let (status, body, took) = self.get(node, path).await;
            assert_eq!((status, body.as_str()), (200, "1"), "{path}");
            (path.clone(), took)
        });
        let answers = futures_util::future::join_all(answers).await;
        let late = answers.into_iter();
        late.filter(|(_, took)| *took > Duration::from_secs(1))
            .collect()
    }
}

/// Both databases and the object are in memory before the statement begins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_and_an_object_in_memory_do_not_wait() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node", &[]).await;
    for path in ["/short/0", "/short/1", "/room/a"] {
        assert_eq!(fleet.ok(&node, path).await, "1");
    }
    let long = fleet.begin(&node, "/long/0").await;
    let late = fleet
        .late(&node, &["/short/1".to_owned(), "/room/a".to_owned()])
        .await;
    assert!(late.is_empty(), "{late:?}");
    let (status, error) = long.await.unwrap().unwrap();
    assert_eq!(status, 500);
    assert!(error.contains("time limit"), "{error}");
    // The database of the statement goes on after it.
    assert_eq!(fleet.ok(&node, "/short/0").await, "1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_forty_databases_few_wait_for_a_long_one() {
    let fleet = Fleet::deployed().await;
    // As many as a node of 256 MiB has.
    let node = fleet.node("node", &[("CELLD_D1_ISOLATES", "10")]).await;
    for n in 0..DATABASES {
        assert_eq!(fleet.ok(&node, &format!("/short/{n}")).await, "1");
    }
    let long = fleet.begin(&node, "/long/0").await;
    let paths: Vec<String> = (1..DATABASES).map(|n| format!("/short/{n}")).collect();
    let late = fleet.late(&node, &paths).await;
    assert!(late.len() <= NEIGHBOURS, "{} wait: {late:?}", late.len());
    assert_eq!(long.await.unwrap().unwrap().0, 500);
}

/// The second request sees all that the first one has written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_to_one_database_keep_their_order() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node", &[]).await;
    fleet.ok(&node, "/make/0").await;
    let first = fleet.begin(&node, "/some/0").await;
    let rows = fleet.ok(&node, "/count/0").await;
    assert_eq!(rows, "1000000");
    assert_eq!(first.await.unwrap(), Some((200, "1000000".to_owned())));
}

/// The database leaves memory under its own statement, and keeps what it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_that_closes_under_its_statement_keeps_its_rows() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node", &[]).await;
    fleet.ok(&node, "/make/0").await;
    fleet.ok(&node, "/one/0").await;
    let state = fleet.http.get(format!("{}/state", node.internal)).send();
    let state = state.await.unwrap().text().await.unwrap();
    let from = state.find("__D1Database:").expect("the database is open");
    let cell = state[from..].split('"').next().unwrap();
    let long = fleet.begin(&node, "/fill/0").await;
    let evict = fleet.http.post(format!("{}/evict/{cell}", node.internal));
    let evicted = tokio::spawn(evict.send());
    let (status, error) = long.await.unwrap().unwrap();
    assert_eq!(status, 500, "{error}");
    evicted.await.unwrap().unwrap();
    assert_eq!(fleet.ok(&node, "/count/0").await, "1");
}

/// The next node has what was acknowledged, and no part of the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_is_killed_under_a_statement_loses_no_row() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("node", &[]).await;
    fleet.ok(&node, "/make/0").await;
    fleet.ok(&node, "/one/0").await;
    let long = fleet.begin(&node, "/fill/0").await;
    node.process.kill().await.unwrap();
    assert_eq!(long.await.unwrap(), None);
    let node = fleet.node("node", &[]).await;
    assert_eq!(fleet.ok(&node, "/count/0").await, "1");
}

/// The commit is in the database, and the bucket does not take it. Nobody hears of the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_that_the_bucket_refuses_is_not_told() {
    let fleet = Fleet::deployed().await;
    let env = [
        ("CELLD_DURABILITY", "bucket"),
        ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "1"),
    ];
    let node = fleet.node("node", &env).await;
    fleet.ok(&node, "/make/0").await;
    fleet.ok(&node, "/one/0").await;
    fleet.s3.misbehave(|call| {
        match call.is_class_a() && call.key.starts_with("cells/__D1Database") {
            true => s3::Fault::Refuse,
            false => s3::Fault::None,
        }
    });
    let (write, read) = tokio::join!(fleet.get(&node, "/one/0"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        fleet.get(&node, "/count/0").await
    });
    assert_eq!(write.0, 500, "{}", write.1);
    assert!(read.0 == 500 || read.1 == "1", "{read:?}");
    fleet.s3.behave();
    let deadline = Instant::now() + Duration::from_secs(60);
    let rows = loop {
        let (status, body, _) = fleet.get(&node, "/count/0").await;
        if status == 200 {
            break body;
        }
        assert!(Instant::now() < deadline, "{body}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // The write is there or not, as its error says, but it does not change any more.
    assert!(["1", "2"].contains(&rows.as_str()), "{rows}");
    assert_eq!(fleet.ok(&node, "/count/0").await, rows);
}
