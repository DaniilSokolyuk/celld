// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `/data/<cell>` on the internal listener, against real nodes and their bucket.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

#[path = "data_api/idle.rs"]
mod idle;
#[path = "data_api/leave.rs"]
mod leave;

const CONFIG: &str = r#"{
  "name":"data", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// Answers with the scope of the object, which has counted its constructions.
const WORKER: &str = r#"
export default {
  fetch: (request, env) => env.ROOM.get(env.ROOM.idFromName("one")).fetch(request),
};
export class Room {
  constructor(state) {
    this.id = state.id.toString();
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS built (x)");
    this.sql.exec("INSERT INTO built VALUES (1)");
  }
  fetch() {
    const { n } = this.sql.exec("SELECT count(*) AS n FROM built").one();
    return new Response(`Room:${this.id} ${n}`);
  }
}"#;

struct Fleet {
    root: tempfile::TempDir,
    s3: s3::S3,
    http: reqwest::Client,
}

struct Node {
    _process: Child,
    public: String,
    internal: String,
}

impl Fleet {
    async fn deployed() -> Self {
        Self::deployed_with(CONFIG, WORKER).await
    }

    async fn deployed_with(config: &str, worker: &str) -> Self {
        let fleet = Self {
            root: tempfile::tempdir().unwrap(),
            s3: s3::S3::serve().await,
            http: reqwest::Client::new(),
        };
        std::fs::write(fleet.root.path().join("wrangler.json"), config).unwrap();
        std::fs::write(fleet.root.path().join("index.js"), worker).unwrap();
        fleet.token("first\n");
        let deployed = fleet.command("cli", &["deploy", "."]).output().await;
        let deployed = deployed.unwrap();
        let stderr = String::from_utf8_lossy(&deployed.stderr);
        assert!(deployed.status.success(), "{stderr}");
        fleet
    }

    fn token(&self, text: &str) {
        std::fs::write(self.root.path().join("token"), text).unwrap();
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
            .env("RUST_LOG", "error")
            .envs(self.s3.env())
            .kill_on_drop(true);
        command
    }

    fn node_command(&self, name: &str) -> Command {
        let mut command = self.command(name, &["--no-control-plane"]);
        command
            .args(["--listen", "127.0.0.1:0"])
            .stdout(Stdio::piped());
        command
    }

    async fn node(&self, name: &str) -> Node {
        let mut command = self.node_command(name);
        command.env("CELLD_DATA_TOKEN_FILE", self.root.path().join("token"));
        Self::start(command).await
    }

    async fn start(mut command: Command) -> Node {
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
            _process: process,
            public: url(public),
            internal: url(internal),
        }
    }

    /// The scope of the object, and how often it was constructed.
    async fn visit(&self, node: &Node) -> (String, u32) {
        let answer = self.http.get(&node.public).send().await.unwrap();
        let text = answer.text().await.unwrap();
        let (scope, built) = text.split_once(' ').expect(&text);
        (scope.to_owned(), built.parse().unwrap())
    }

    async fn get(&self, node: &Node, path: &str, token: Option<&str>) -> (u16, Value) {
        let mut request = self.http.get(format!("{}{path}", node.internal));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let answer = request.send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap())
    }

    async fn reload(&self, node: &Node) -> u16 {
        let request = self.http.post(format!("{}/reload", node.internal));
        request.send().await.unwrap().status().as_u16()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_token_opens_the_paths_and_changes_with_a_reload() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let (scope, _) = fleet.visit(&node).await;
    let path = format!("/data/{scope}");

    let denied = json!({"error": "a valid token is required", "state": "not_run"});
    for token in [None, Some("other"), Some("firs"), Some("first1"), Some("")] {
        assert_eq!(fleet.get(&node, &path, token).await, (401, denied.clone()));
    }
    let (status, body) = fleet.get(&node, &path, Some("first")).await;
    assert_eq!((status, &body["node"]), (200, &json!("node")), "{body}");
    assert!(body["bytes"].as_u64().unwrap() >= 4096, "{body}");

    // The application has no such path.
    let public = fleet.http.get(format!("{}{path}", node.public));
    let public = public.bearer_auth("first").send().await.unwrap();
    assert!(public.text().await.unwrap().starts_with("Room:"));

    fleet.token("second");
    assert_eq!(fleet.get(&node, &path, Some("second")).await.0, 401);
    assert_eq!(fleet.reload(&node).await, 200);
    assert_eq!(fleet.get(&node, &path, Some("first")).await.0, 401);
    assert_eq!(fleet.get(&node, &path, Some("second")).await.0, 200);
    fleet.token(" \n");
    assert_eq!(fleet.reload(&node).await, 422);
    assert_eq!(fleet.get(&node, &path, Some("second")).await.0, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_a_token_file_has_no_such_path() {
    let fleet = Fleet::deployed().await;
    let node = Fleet::start(fleet.node_command("node")).await;
    let (scope, _) = fleet.visit(&node).await;
    let path = format!("/data/{scope}");
    let unknown = (404, json!({"error": "not_found"}));
    assert_eq!(fleet.get(&node, &path, Some("first")).await, unknown);
    assert_eq!(fleet.get(&node, "/nowhere", None).await, unknown);

    fleet.token("");
    let mut empty = fleet.node_command("other");
    empty.env("CELLD_DATA_TOKEN_FILE", fleet.root.path().join("token"));
    let ended = tokio::time::timeout(Duration::from_secs(60), empty.output()).await;
    let ended = ended.expect("the node runs").unwrap();
    let stderr = String::from_utf8_lossy(&ended.stderr);
    assert!(
        !ended.status.success() && stderr.contains("must hold one token"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cell_that_does_not_exist_stays_that_way() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let missing = format!("Room:{}", "a".repeat(64));
    let (status, body) = fleet
        .get(&node, &format!("/data/{missing}"), Some("first"))
        .await;
    assert_eq!((status, &body["error"]), (404, &json!("no such cell")));
    assert_eq!(body["state"], "not_run");
    assert_eq!(fleet.s3.keys(&format!("cells/{missing}")), [""; 0]);
    for (path, status) in [
        ("/data/", 400),
        ("/data/Room", 400),
        ("/data/Room:a/x", 404),
    ] {
        assert_eq!(
            fleet.get(&node, path, Some("first")).await.0,
            status,
            "{path}"
        );
    }
}

/// The node that is asked is not the owner, and then the owner is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_node_answers_and_the_object_is_not_constructed() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let (scope, built) = fleet.visit(&owner).await;
    assert_eq!(built, 1);
    let other = fleet.node("other").await;
    let path = format!("/data/{scope}");
    let (status, body) = fleet.get(&other, &path, Some("first")).await;
    assert_eq!((status, &body["node"]), (200, &json!("owner")), "{body}");

    // Reading from outside asks the bucket for the record of the cell, and writes nothing
    // about it. The cell is idle, so nobody else does.
    tokio::time::sleep(Duration::from_secs(2)).await;
    fleet.s3.take_calls();
    for _ in 0..5 {
        assert_eq!(fleet.get(&owner, &path, Some("first")).await.0, 200);
        assert_eq!(fleet.get(&other, &path, Some("first")).await.0, 200);
    }
    let cell = format!("cells/{scope}");
    let calls = fleet.s3.take_calls();
    let calls: Vec<_> = (calls.iter().filter(|call| call.key.starts_with(&cell)))
        .map(|call| (call.op, call.key.clone()))
        .collect();
    assert_eq!(calls, vec![("GET", format!("{cell}/own.json")); 5]);

    drop(owner);
    let (status, body) = fleet.get(&other, &path, Some("first")).await;
    assert_eq!((status, &body["node"]), (200, &json!("other")), "{body}");
    // This visit constructs it for the second time, and the request before it did not.
    assert_eq!(fleet.visit(&other).await, (scope, 2));
}
