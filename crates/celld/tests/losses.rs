// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The cases of lost data, as an operator reads them: from a node, from the command
//! line, and from a fleet that lost nothing. `rolling_restart` has the pairs.

use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

const CONFIG: &str = r#"{
  "name":"losses", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// `PUT` adds a row, and every answer is the number of rows: of an object, or at `/db` of
/// a database. `/say` prints its body and throws it.
const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/say") {
      const text = await request.text();
      console.log(text);
      throw new Error(text);
    }
    if (pathname !== "/db") return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request);
    await env.DB.prepare("CREATE TABLE IF NOT EXISTS t (x)").run();
    if (request.method === "PUT") await env.DB.prepare("INSERT INTO t VALUES (1)").run();
    return new Response(String(await env.DB.prepare("SELECT count(*) AS n FROM t").first("n")));
  },
};
export class Room {
  constructor(state) {
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS t (x)");
  }
  fetch(request) {
    if (request.method === "PUT") this.sql.exec("INSERT INTO t VALUES (1)");
    return new Response(String(this.sql.exec("SELECT count(*) AS n FROM t").one().n));
  }
}"#;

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
            http: reqwest::Client::new(),
        };
        std::fs::write(fleet.root.path().join("wrangler.json"), CONFIG).unwrap();
        std::fs::write(fleet.root.path().join("index.js"), WORKER).unwrap();
        fleet.run(&["deploy", "."]).await;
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
            .env("CELLD_TTL_MS", "3000")
            .env("CELLD_MAX_RSS_MB", "0")
            .env("RUST_LOG", "error")
            .envs(self.s3.env())
            .kill_on_drop(true);
        command
    }

    async fn run(&self, args: &[&str]) -> String {
        let done = self.command("cli", args).output().await.unwrap();
        let stderr = String::from_utf8_lossy(&done.stderr);
        assert!(done.status.success(), "{stderr}");
        String::from_utf8(done.stdout).unwrap()
    }

    async fn node(&self, name: &str) -> Node {
        self.node_with(name, &[]).await
    }

    async fn node_with(&self, name: &str, env: &[(&str, &str)]) -> Node {
        let mut command = self.command(name, &["--no-control-plane"]);
        command
            .args(["--listen", "127.0.0.1:0"])
            .envs(env.iter().copied())
            .stdout(Stdio::piped());
        let mut process = command.spawn().unwrap();
        let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
        let listens = async {
            let (mut public, mut internal) = (None, None);
            while public.is_none() || internal.is_none() {
                let line = lines.next_line().await.unwrap().expect("the node exited");
                let address = |prefix| {
                    let rest: Option<&str> = line.strip_prefix(prefix);
                    let rest = rest?.split_whitespace().next()?;
                    Some(format!("http://{}", rest.trim_start_matches("http://")))
                };
                public = public.or(address("celld listening on "));
                internal = internal.or(address("celld internal listening on "));
            }
            (public.unwrap(), internal.unwrap())
        };
        let listens = tokio::time::timeout(Duration::from_secs(60), listens).await;
        let (public, internal) = listens.expect("no node");
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        Node {
            process,
            public,
            internal,
        }
    }

    /// The number of rows, once the object answers.
    async fn rows(&self, node: &Node, method: reqwest::Method) -> usize {
        self.rows_at(node, "/", method).await
    }

    async fn rows_at(&self, node: &Node, path: &str, method: reqwest::Method) -> usize {
        let started = Instant::now();
        loop {
            let url = format!("{}{path}", node.public);
            let request = self.http.request(method.clone(), url);
            let answer = request.send().await.unwrap();
            let (status, text) = (answer.status(), answer.text().await.unwrap());
            if status == 200 {
                return text.parse().unwrap();
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{status} {text}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn write(&self, node: &Node) -> usize {
        self.rows(node, reqwest::Method::PUT).await
    }

    async fn get(&self, node: &Node, path: &str) -> (u16, Value) {
        let request = self.http.get(format!("{}{path}", node.internal));
        let answer = request.send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap())
    }

    /// Ask for the cell at `path` until this many cases are open.
    async fn cases_of(&self, node: &Node, path: &str, count: usize) -> Vec<Value> {
        let url = format!("{}{path}", node.public);
        let asks = async {
            loop {
                let answer = self.http.get(&url).send().await.unwrap();
                assert_ne!(answer.status(), 200, "{path} opens");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        celld::asyncrt::select! {
            cases = self.open_cases(node, count) => cases,
            () = asks => unreachable!(),
        }
    }

    /// Ask until this many cases are open.
    async fn open_cases(&self, node: &Node, count: usize) -> Vec<Value> {
        let started = Instant::now();
        loop {
            let (status, page) = self.get(node, "/losses").await;
            assert_eq!(status, 200, "{page}");
            let cases = page["losses"].as_array().unwrap();
            if cases.len() == count {
                return cases.clone();
            }
            assert!(started.elapsed() < Duration::from_secs(30), "{page}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// An object from the middle of a history is gone. The cell stays closed, and opens as
/// soon as the object is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gap_in_the_history_is_a_proven_loss_at_the_first_open() {
    let fleet = Fleet::deployed().await;
    let mut first = fleet.node("first").await;
    for rows in 1..=8 {
        assert_eq!(fleet.write(&first).await, rows);
    }
    first.process.kill().await.unwrap();
    let mut objects = fleet.s3.keys("cells/Room:");
    objects.retain(|key| key.contains("/ltx/") && key.ends_with(".ltx"));
    // Nothing has merged them within this second.
    assert!(objects.len() > 4, "{objects:?}");
    let bucket = fleet.s3.open();
    let missing = &objects[objects.len() / 2];
    let (body, _) = bucket.get(missing).await.unwrap().unwrap();
    bucket.delete(missing).await.unwrap();

    let mut second = fleet.node("second").await;
    let cases = fleet.cases_of(&second, "/", 2).await;
    let scope = missing.split('/').nth(1).unwrap();
    let of = |kind: &str| cases.iter().find(|case| case["kind"] == kind).unwrap();
    let loss = of("loss");
    assert_eq!(loss["certainty"], "proven");
    assert_eq!(
        (&loss["cell"], &loss["node"]),
        (&json!(scope), &json!("second"))
    );
    assert!(loss["from"].as_str() < loss["to"].as_str(), "{loss}");
    assert_eq!(of("unavailable")["reason"], "history_gap");
    let (_, state) = fleet.get(&second, "/state").await;
    let counted = json!({"proven": 1, "possible": 0, "unavailable": 1});
    assert_eq!(state["losses"], counted);

    bucket.put(missing, body).await.unwrap();
    assert_eq!(fleet.rows(&second, reqwest::Method::GET).await, 8);
    fleet.open_cases(&second, 0).await;
    second.process.kill().await.unwrap();

    // No node runs now.
    assert_eq!(fleet.run(&["losses", "--json"]).await, "");
    let all = fleet.run(&["losses", "--json", "--all"]).await;
    let all: Vec<Value> = all
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(all.len(), 2, "{all:?}");
    assert!(all.iter().all(|case| case["resolved"] == true), "{all:?}");
    assert!(fleet
        .run(&["losses", "--all"])
        .await
        .contains("loss proven history_gap"));
}

/// Nothing of a database can be read any more: each of its objects is there, with the right
/// size and other bytes. The database of the object beside it is well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_whose_files_are_damaged_is_a_case_when_that_lasts() {
    let fleet = Fleet::deployed().await;
    let mut first = fleet.node("first").await;
    assert_eq!(fleet.write(&first).await, 1);
    for rows in 1..=3 {
        let put = fleet.rows_at(&first, "/db", reqwest::Method::PUT).await;
        assert_eq!(put, rows);
    }
    first.process.kill().await.unwrap();
    let bucket = fleet.s3.open();
    let mut kept = Vec::new();
    for key in fleet.s3.keys("cells/__D1Database:") {
        if key.ends_with(".ltx") {
            let (body, _) = bucket.get(&key).await.unwrap().unwrap();
            bucket.put(&key, vec![7; body.len()]).await.unwrap();
            kept.push((key, body));
        }
    }
    assert!(!kept.is_empty());

    let soon = [("CELLD_LOSS_UNAVAILABLE_MS", "3000")];
    let second = fleet.node_with("second", &soon).await;
    let cases = fleet.cases_of(&second, "/db", 1).await;
    let scope = kept[0].0.split('/').nth(1).unwrap();
    assert_eq!(cases[0]["cell"], scope, "{cases:?}");
    assert_eq!(cases[0]["kind"], "unavailable", "{cases:?}");
    assert_eq!(cases[0]["reason"], "cannot_open", "{cases:?}");
    assert_eq!(fleet.rows(&second, reqwest::Method::GET).await, 1);

    for (key, body) in kept {
        bucket.put(&key, body).await.unwrap();
    }
    assert_eq!(fleet.rows_at(&second, "/db", reqwest::Method::GET).await, 3);
    fleet.open_cases(&second, 0).await;
}

/// The bucket has a database, and not whose it is. Nobody opens it as a new and empty one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_without_the_record_of_its_owner_is_a_case_at_once() {
    let fleet = Fleet::deployed().await;
    let mut first = fleet.node("first").await;
    for _ in 0..3 {
        fleet.rows_at(&first, "/db", reqwest::Method::PUT).await;
    }
    first.process.kill().await.unwrap();
    let mut record = fleet.s3.keys("cells/__D1Database:");
    record.retain(|key| key.ends_with("/own.json"));
    let [record] = &record[..] else {
        panic!("{record:?}");
    };
    let bucket = fleet.s3.open();
    let (owner, _) = bucket.get(record).await.unwrap().unwrap();
    bucket.delete(record).await.unwrap();

    let second = fleet.node("second").await;
    let cases = fleet.cases_of(&second, "/db", 1).await;
    assert_eq!(cases[0]["reason"], "owner_record_missing", "{cases:?}");
    assert_eq!(cases[0]["cell"], record.split('/').nth(1).unwrap());

    // As docs/guarantees.md says to repair it.
    let mut owner: Value = serde_json::from_slice(&owner).unwrap();
    owner["node"] = "".into();
    bucket
        .put(record, serde_json::to_vec(&owner).unwrap())
        .await
        .unwrap();
    assert_eq!(fleet.rows_at(&second, "/db", reqwest::Method::GET).await, 3);
    fleet.open_cases(&second, 0).await;
}

/// The cases come from what the node does, and not from words.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_application_cannot_make_a_case_with_words() {
    let fleet = Fleet::deployed().await;
    let node = fleet
        .node_with("node", &[("CELLD_CONSOLE_JSON", "1")])
        .await;
    fleet.write(&node).await;
    for words in [
        "celld restore failed for Room:1: x",
        "2026-01-01T00:00:00Z  WARN celld::node_log: declared bounded loss: x",
        r#"{"event":"loss_case","kind":"loss","cell":"Room:1"}"#,
    ] {
        let said = fleet.http.post(format!("{}/say", node.public));
        let said = said.body(words).send().await.unwrap();
        assert_ne!(said.status(), 200, "{words}");
    }
    let (_, all) = fleet.get(&node, "/losses?all=1").await;
    assert_eq!(all["losses"], json!([]));
    let (_, state) = fleet.get(&node, "/state").await;
    let none = json!({"proven": 0, "possible": 0, "unavailable": 0});
    assert_eq!(state["losses"], none);
}

/// A node alone answers a write only once the bucket has it, so its disk has nothing
/// that is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_alone_that_is_killed_with_its_disk_loses_nothing() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("node-0").await;
    let mut written = 0;
    for name in ["node-1", "node-2"] {
        for _ in 0..5 {
            written = fleet.write(&node).await;
        }
        node.process.kill().await.unwrap();
        node = fleet.node(name).await;
        assert_eq!(fleet.rows(&node, reqwest::Method::GET).await, written);
    }
    assert_eq!(written, 10);
    assert_eq!(fleet.s3.keys("losses/"), [""; 0]);
}

/// The number of stops is `LOSSES_STOPS`, by default a few.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stops_and_starts_under_writes_make_no_case() {
    let stops = std::env::var("LOSSES_STOPS").map_or(4, |stops| stops.parse().unwrap());
    let fleet = Fleet::deployed().await;
    let mut written = 0;
    for stop in 0..stops {
        let mut node = fleet.node(&format!("node-{}", stop % 2)).await;
        written = fleet.write(&node).await.max(written);
        let writes = async {
            loop {
                let Ok(answer) = fleet.http.put(&node.public).send().await else {
                    return;
                };
                if answer.status() == 200 {
                    written = answer.text().await.unwrap().parse().unwrap();
                }
            }
        };
        let pid = node.process.id().unwrap().to_string();
        let stopped = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
            assert!(kill.unwrap().success());
        };
        tokio::join!(writes, stopped);
        node.process.wait().await.unwrap();
    }
    let node = fleet.node("last").await;
    assert!(fleet.rows(&node, reqwest::Method::GET).await >= written);
    assert_eq!(fleet.s3.keys("losses/"), [""; 0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_question_for_the_cases_is_refused() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let none = json!({"losses": [], "next": null});
    let good = "/losses?all=1&limit=1000&after=00-ff";
    assert_eq!(fleet.get(&node, good).await, (200, none));
    for query in [
        "limit=0",
        "limit=1001",
        "limit=x",
        "all=yes",
        "after=../x",
        "x=1",
    ] {
        let (status, _) = fleet.get(&node, &format!("/losses?{query}")).await;
        assert_eq!(status, 400, "{query}");
    }
}
