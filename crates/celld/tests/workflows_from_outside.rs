// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `/data/workflows/…` on the internal listener, against real nodes and their bucket.

use std::process::Stdio;
use std::time::{Duration, Instant};

use reqwest::Method;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

const CONFIG: &str = r#"{
  "name":"flows", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "workflows":[
    {"name":"jobs","binding":"JOBS","class_name":"Job"},
    {"name":"makers","binding":"MAKERS","class_name":"Maker"}
  ]
}"#;

const WORKER: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";
import { NonRetryableError } from "cloudflare:workflows";
export class Job extends WorkflowEntrypoint {
  async run(event, step) {
    const { kind } = event.payload ?? {};
    const first = await step.do("first", async ({ attempt }) => {
      if (kind === "again" && attempt === 1) throw new Error("not yet");
      return { n: 1, attempt };
    });
    if (kind === "fail") throw new NonRetryableError("as asked");
    if (kind === "same") return event.payload;
    if (kind === "values") {
      return await step.do('a "step" with \u2028 and \u00e4', async () => ({
        big: 2n ** 63n, at: new Date(0), map: new Map([["a", 1]]), nothing: undefined, null: null,
      }));
    }
    if (kind === "parallel") {
      await Promise.all([
        (async () => { await step.sleep("nap", "1 second"); await step.do("after", async () => 1); })(),
        (async () => { for (let n = 0; n < 6; n++) await step.do("b" + n, async () => n); })(),
      ]);
    }
    if (kind === "hostile") {
      const circle = {};
      circle.again = circle;
      let twice = "x".repeat(100);
      for (let n = 0; n < 40; n++) twice = [twice, twice];
      await step.do("half", async () => ({ ["k\ud83d"]: "ok \u{1f600}".slice(0, 4) }));
      await step.do("circle", async () => circle);
      await step.do("twice", async () => twice);
      await step.do("bytes", async () => new Uint8Array([1, 2, 255]));
      await step.do("large", async () => new Uint8Array((1 << 20) - 100).fill(255));
      await step.do("wrong", async () => { throw new NonRetryableError("no \u{1f600}".slice(0, 4)); });
    }
    if (kind === "steps") {
      for (let n = 0; n < 12; n++) await step.do("same name", async () => "x".repeat(1_000_000));
    }
    if (kind === "busy") {
      for (let n = 0; n < 20; n++) await step.do("tick", () => new Promise((done) => setTimeout(done, 200)));
    }
    if (kind === "long") await step.sleep("nap", "2 hours");
    if (kind === "event") {
      return { got: (await step.waitForEvent("word", { type: "word" })).payload };
    }
    return first;
  }
}
export class Maker extends WorkflowEntrypoint {
  async run(event, step) {
    await step.do("make", async () => { await this.env.JOBS.create({ id: event.payload.id }); });
  }
}
export default { async fetch(request, env) {
  const [, what, id] = new URL(request.url).pathname.split("/");
  if (what === "make") return new Response((await env.MAKERS.create({ params: { id } })).id);
  if (what === "delete") { await (await env.JOBS.get(id)).delete(); return new Response(); }
  if (what === "many") {
    const from = Date.now();
    const batches = Array.from({ length: Number(id) / 100 }, (_, batch) =>
      Array.from({ length: 100 }, (_, n) => ({ id: `many-${batch}-${n}` })));
    await Promise.all(batches.map((batch) => env.JOBS.createBatch(batch)));
    return Response.json(Date.now() - from);
  }
} };
"#;

const JOBS: &str = "/data/workflows/flows/jobs/runs";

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
        let fleet = Self {
            root: tempfile::tempdir().unwrap(),
            s3: s3::S3::serve().await,
            http: reqwest::Client::new(),
        };
        std::fs::write(fleet.root.path().join("wrangler.json"), CONFIG).unwrap();
        std::fs::write(fleet.root.path().join("index.js"), WORKER).unwrap();
        std::fs::write(fleet.root.path().join("token"), "token").unwrap();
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
            .env("CELLD_DATA_TOKEN_FILE", self.root.path().join("token"))
            .env("RUST_LOG", "error")
            .envs(self.s3.env())
            .kill_on_drop(true);
        command
    }

    async fn node(&self, name: &str) -> Node {
        self.node_with(name, &[]).await
    }

    async fn node_with(&self, name: &str, env: &[(&str, &str)]) -> Node {
        let mut command = self.command(name, &["--no-control-plane"]);
        command.envs(env.iter().copied());
        command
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
            _process: process,
            public: url(public),
            internal: url(internal),
        }
    }

    async fn ask(&self, node: &Node, method: Method, path: &str, body: Value) -> (u16, Value) {
        let url = format!("{}{path}", node.internal);
        let mut request = self.http.request(method, url).bearer_auth("token");
        if !body.is_null() {
            request = request.body(body.to_string());
        }
        let answer = request.send().await.unwrap();
        let status = answer.status().as_u16();
        let text = answer.text().await.unwrap();
        let body = serde_json::from_str(&text).unwrap_or_else(|_| panic!("{path}: {text}"));
        (status, body)
    }

    /// The answer to a `GET` that succeeds.
    async fn get(&self, node: &Node, path: &str) -> Value {
        let (status, body) = self.ask(node, Method::GET, path, Value::Null).await;
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    async fn post(&self, node: &Node, path: &str, body: Value) -> (u16, Value) {
        self.ask(node, Method::POST, path, body).await
    }

    async fn public(&self, node: &Node, path: &str) -> (u16, String) {
        let answer = self.http.get(format!("{}{path}", node.public)).send();
        let answer = answer.await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    }

    /// Wait until the run has this status, and until the list says so too.
    async fn reaches(&self, node: &Node, id: &str, status: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let run = self.get(node, &format!("{JOBS}/{id}")).await;
            let listed = self.listed(node, id).await;
            if run["status"] == status && listed.as_deref() == Some(status) {
                return run;
            }
            assert!(Instant::now() < deadline, "{run}, listed as {listed:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn listed(&self, node: &Node, id: &str) -> Option<String> {
        let page = self.get(node, &format!("{JOBS}?limit=1000")).await;
        let runs = page["runs"].as_array().unwrap();
        let run = runs.iter().find(|run| run["id"] == id)?;
        Some(run["status"].as_str().unwrap().to_owned())
    }
}

fn ids(page: &Value) -> Vec<&str> {
    let runs = page["runs"].as_array().unwrap().iter();
    runs.map(|run| run["id"].as_str().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_plane_drives_a_run() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let empty = json!({"runs": [], "cursor": null, "complete_since_ms": null});
    assert_eq!(fleet.get(&node, JOBS).await, empty);

    let new = json!([
        {"id": "a", "params": {"kind": "event"}},
        {"id": "again", "params": {"kind": "fail"}},
        {"id": "long", "params": {"kind": "long"}}
    ]);
    let (status, made) = fleet.post(&node, JOBS, new).await;
    assert_eq!(status, 200, "{made}");
    assert!(made["runs"]
        .as_array()
        .unwrap()
        .iter()
        .all(|run| run["created"] == true));
    let (_, made) = fleet.post(&node, JOBS, json!([{"id": "a"}, {}])).await;
    assert_eq!(made["runs"][0]["code"], "exists");
    assert_eq!(made["runs"][0]["created"], false);
    let own = made["runs"][1]["id"].as_str().unwrap().to_owned();
    fleet.reaches(&node, &own, "complete").await;

    let failed = fleet.reaches(&node, "again", "errored").await;
    assert_eq!(failed["error"]["message"], "as asked");

    // Each state that a run can be brought into, and each that forbids it.
    let act = |action: &'static str, body: Value| {
        let (fleet, node) = (&fleet, &node);
        async move { fleet.post(node, &format!("{JOBS}/a/{action}"), body).await }
    };
    fleet.reaches(&node, "a", "waiting").await;
    assert_eq!(act("pause", Value::Null).await.1["status"], "paused");
    fleet.reaches(&node, "a", "paused").await;
    assert_eq!(act("resume", Value::Null).await.0, 200);
    fleet.reaches(&node, "a", "waiting").await;
    let (status, refused) = act("resume", Value::Null).await;
    assert_eq!((status, &refused["code"]), (409, &json!("wrong_state")));
    assert_eq!(refused["status"], "waiting");
    assert_eq!(refused["state"], "not_run");
    let word = json!({"type": "word", "payload": {"said": "hello"}});
    assert_eq!(act("event", word.clone()).await.0, 200);
    let done = fleet.reaches(&node, "a", "complete").await;
    assert_eq!(done["output"], json!({"got": {"said": "hello"}}));
    assert!(done["ended_ms"].as_u64() >= done["created_ms"].as_u64());
    for (action, body) in [
        ("pause", Value::Null),
        ("terminate", Value::Null),
        ("event", word),
    ] {
        let (status, refused) = act(action, body).await;
        assert_eq!(
            (status, &refused["code"]),
            (409, &json!("wrong_state")),
            "{action}"
        );
    }

    let steps = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    let steps = steps["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["name"], "first");
    assert_eq!(steps[0]["attempts"], 1);
    assert_eq!(steps[0]["output"], json!({"n": 1, "attempt": 1}));
    assert_eq!(steps[1]["type"], "waitForEvent");
    assert!(steps.iter().all(|step| step["status"] == "completed"
        && step["ended_ms"].as_u64() >= step["started_ms"].as_u64()
        && step["started_ms"].is_u64()));
    let page = fleet.get(&node, &format!("{JOBS}/a/steps?limit=1")).await;
    let next = format!("{JOBS}/a/steps?limit=1&cursor={}", page["cursor"]);
    assert_eq!(fleet.get(&node, &next).await["steps"][0]["name"], "word");

    // A restart that is refused leaves the list as it was.
    let nowhere = json!({"from": {"name": "nowhere", "type": "do"}});
    let (status, refused) = act("restart", nowhere).await;
    assert_eq!((status, &refused["code"]), (400, &json!("invalid")));
    assert_eq!(fleet.listed(&node, "a").await.as_deref(), Some("complete"));

    // From the second step on: the first one keeps its result.
    let from = json!({"from": {"name": "word", "type": "waitForEvent"}});
    assert_eq!(act("restart", from).await.0, 200);
    let waiting = fleet.reaches(&node, "a", "waiting").await;
    assert_eq!(waiting["ended_ms"], Value::Null, "{waiting}");
    let steps = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    assert_eq!(steps["steps"][0]["output"], json!({"n": 1, "attempt": 1}));
    assert_eq!(
        (&steps["steps"][1]["status"], &steps["complete"]),
        (&json!("waiting"), &json!(true))
    );
    assert_eq!(
        act("terminate", Value::Null).await.1["status"],
        "terminated"
    );
    fleet.reaches(&node, "a", "terminated").await;

    // What is not there stays that way.
    let unknown = format!("{JOBS}/nobody");
    for (method, path) in [
        (Method::GET, unknown.clone()),
        (Method::GET, format!("{unknown}/steps")),
        (Method::POST, format!("{unknown}/pause")),
        (Method::DELETE, unknown),
    ] {
        let (status, body) = fleet.ask(&node, method, &path, Value::Null).await;
        assert_eq!(
            (status, &body["code"]),
            (404, &json!("no_such_run")),
            "{path}"
        );
    }
    let (scope, _) = celld::engine_api::workflow_cell("flows", "jobs", Some("nobody"));
    assert_eq!(fleet.s3.keys(&format!("cells/{scope}")), [""; 0]);
    let other = "/data/workflows/flows/nothing/runs";
    let (status, body) = fleet.ask(&node, Method::GET, other, Value::Null).await;
    assert_eq!((status, &body["code"]), (404, &json!("no_such_workflow")));
    for wrong in [
        json!([]),
        json!({}),
        json!([{"id": "a b"}]),
        json!([{"name": "a"}]),
    ] {
        let (status, body) = fleet.post(&node, JOBS, wrong.clone()).await;
        assert_eq!((status, &body["code"]), (400, &json!("invalid")), "{wrong}");
    }
    for wrong in [
        "status=done",
        "limit=0",
        "limit=1001",
        "cursor=x",
        "from=x",
        "order=up",
    ] {
        let path = format!("{JOBS}?{wrong}");
        assert_eq!(
            fleet.ask(&node, Method::GET, &path, Value::Null).await.0,
            400,
            "{wrong}"
        );
    }

    // Deleted runs leave the list.
    let path = format!("{JOBS}/delete");
    let (_, gone) = fleet
        .post(&node, &path, json!({"ids": ["a", "nobody"]}))
        .await;
    assert_eq!(gone["deleted"], json!(["a"]));
    assert_eq!(gone["errors"][0]["code"], "no_such_run");
    assert_eq!(fleet.listed(&node, "a").await, None);
    let path = format!("{JOBS}/long");
    let (status, _) = fleet.ask(&node, Method::DELETE, &path, Value::Null).await;
    assert_eq!(status, 200);
    assert_eq!(fleet.listed(&node, "long").await, None);
    let again = json!([{"id": "a"}]);
    assert_eq!(
        fleet.post(&node, JOBS, again).await.1["runs"][0]["created"],
        true
    );
    fleet.reaches(&node, "a", "complete").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_list_has_every_run_in_pages() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let since = fleet.public(&owner, "/make/by-another").await;
    assert_eq!(since.0, 200, "{since:?}");
    fleet.reaches(&owner, "by-another", "complete").await;
    let first = fleet.get(&owner, &format!("{JOBS}/by-another")).await["created_ms"].clone();
    for n in 0..24 {
        let kind = if n % 4 == 0 { "long" } else { "quick" };
        let run = json!([{"id": format!("r{n:02}"), "params": {"kind": kind}}]);
        assert_eq!(fleet.post(&owner, JOBS, run).await.0, 200);
    }
    for n in 0..24 {
        let status = if n % 4 == 0 { "waiting" } else { "complete" };
        fleet.reaches(&owner, &format!("r{n:02}"), status).await;
    }
    // The node that is asked does not have the list.
    let node = fleet.node("other").await;
    let mut expected: Vec<String> = (0..24).rev().map(|n| format!("r{n:02}")).collect();
    expected.push("by-another".to_owned());
    let mut found: Vec<String> = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = fleet.get(&node, &format!("{JOBS}?limit=10{cursor}")).await;
        assert!(page["complete_since_ms"].is_u64(), "{page}");
        found.extend(ids(&page).iter().map(|id| id.to_string()));
        match page["cursor"].as_str() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    // Two of one millisecond stand in the order of their ids.
    assert_eq!(found, expected);
    let waiting = fleet
        .get(&node, &format!("{JOBS}?status=waiting&limit=3"))
        .await;
    assert_eq!(ids(&waiting), ["r20", "r16", "r12"]);
    let cursor = waiting["cursor"].as_str().unwrap();
    let rest = format!("{JOBS}?status=waiting&limit=3&cursor={cursor}");
    let rest = fleet.get(&node, &rest).await;
    assert_eq!(
        (ids(&rest), &rest["cursor"]),
        (vec!["r08", "r04", "r00"], &Value::Null)
    );
    let oldest = fleet.get(&node, &format!("{JOBS}?to={first}")).await;
    assert_eq!(ids(&oldest), ["by-another"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn odd_names_and_values() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    // Names of actions and prototypes are ids like others.
    let odd = [
        "delete",
        "steps",
        "constructor",
        "__proto__",
        "0",
        "_",
        &"a".repeat(100),
    ];
    let new: Vec<Value> = odd.iter().map(|id| json!({"id": id})).collect();
    let (_, made) = fleet.post(&node, JOBS, new.into()).await;
    assert!(
        made["runs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|run| run["created"] == true),
        "{made}"
    );
    for id in odd {
        fleet.reaches(&node, id, "complete").await;
    }
    for id in ["a%2Fb", "-a", "a.b", "%C3%A4", "a%20b", &"a".repeat(101)] {
        let path = format!("{JOBS}/{id}");
        let (status, body) = fleet.ask(&node, Method::GET, &path, Value::Null).await;
        assert_eq!(
            (status, &body["code"]),
            (404, &json!("no_such_run")),
            "{id}: {body}"
        );
    }

    // What goes in comes out: text of any kind, no value at all, and numbers up to 2^53.
    for (id, params) in [
        (
            "text",
            json!({"kind": "same", "a'\"b": "\u{0} \u{2028} \u{1f600} ä"}),
        ),
        (
            "numbers",
            json!({"kind": "same", "n": [9007199254740991_u64, -9007199254740991_i64, 0.1]}),
        ),
        (
            "deep",
            json!({"kind": "same", "a": {"b": [[], {}, null, true]}}),
        ),
    ] {
        let new = json!([{"id": id, "params": params}]);
        assert_eq!(fleet.post(&node, JOBS, new).await.0, 200);
        assert_eq!(
            fleet.reaches(&node, id, "complete").await["output"],
            params,
            "{id}"
        );
    }
    let values = json!([{"id": "values", "params": {"kind": "values"}}]);
    fleet.post(&node, JOBS, values).await;
    let values = fleet.reaches(&node, "values", "complete").await;
    let expected = json!({
        "big": "9223372036854775808", "at": "1970-01-01T00:00:00.000Z", "map": {}, "null": null,
    });
    assert_eq!(values["output"], expected);
    let steps = fleet.get(&node, &format!("{JOBS}/values/steps")).await;
    assert_eq!(steps["steps"][1]["name"], "a \"step\" with \u{2028} and ä");

    // Parameters over 1 MiB are refused, and leave no run behind.
    let large = json!([{"id": "large", "params": "x".repeat(1 << 20)}]);
    let (_, made) = fleet.post(&node, JOBS, large).await;
    assert_eq!(made["runs"][0]["created"], false, "{made}");
    assert_eq!(made["runs"][0]["code"], "invalid", "{made}");
    let path = format!("{JOBS}/large");
    assert_eq!(
        fleet.ask(&node, Method::GET, &path, Value::Null).await.0,
        404
    );
    let (status, _) = fleet.post(&node, JOBS, json!("x".repeat(9 << 20))).await;
    assert_eq!(status, 413);

    // Twelve steps of one name with a result of 1 MB each come in pages of about 4 MiB.
    fleet
        .post(
            &node,
            JOBS,
            json!([{"id": "many", "params": {"kind": "steps"}}]),
        )
        .await;
    fleet.reaches(&node, "many", "complete").await;
    let (mut counts, mut pages, mut cursor) = (Vec::new(), 0, String::new());
    loop {
        let page = fleet
            .get(&node, &format!("{JOBS}/many/steps?limit=1000{cursor}"))
            .await;
        assert!(page.to_string().len() < 6 << 20);
        let steps = page["steps"].as_array().unwrap();
        counts.extend(
            steps
                .iter()
                .map(|step| (step["name"].clone(), step["count"].clone())),
        );
        pages += 1;
        match page["cursor"].as_u64() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    let mut expected = vec![(json!("first"), json!(1))];
    expected.extend((1..=12).map(|count| (json!("same name"), json!(count))));
    assert_eq!(counts, expected);
    assert!((3..=5).contains(&pages), "{pages}");

    // A state that is there already is no error, and of two at a time one creates the run.
    fleet
        .post(
            &node,
            JOBS,
            json!([{"id": "long", "params": {"kind": "long"}}]),
        )
        .await;
    fleet.reaches(&node, "long", "waiting").await;
    for _ in 0..2 {
        let (status, paused) = fleet
            .post(&node, &format!("{JOBS}/long/pause"), Value::Null)
            .await;
        assert_eq!((status, &paused["status"]), (200, &json!("paused")));
    }
    let twice = || fleet.post(&node, JOBS, json!([{"id": "twice"}]));
    let (one, two) = tokio::join!(twice(), twice());
    let created = [one, two].map(|(_, made)| made["runs"][0]["created"] == true);
    assert_ne!(created[0], created[1]);
}

/// After the sleep the replay counts its calls again, and a new step gets a number that one of
/// the other branch has had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn steps_of_two_branches_are_all_there() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let new = json!([{"id": "a", "params": {"kind": "parallel"}}]);
    fleet.post(&node, JOBS, new).await;
    fleet.reaches(&node, "a", "complete").await;
    let (mut names, mut ordinals, mut cursor) = (Vec::new(), Vec::new(), String::new());
    loop {
        let path = format!("{JOBS}/a/steps?limit=2{cursor}");
        let page = fleet.get(&node, &path).await;
        for step in page["steps"].as_array().unwrap() {
            names.push(step["name"].as_str().unwrap().to_owned());
            ordinals.push(step["ordinal"].as_u64().unwrap());
        }
        match page["cursor"].as_u64() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    let expected = ["first", "nap", "b0", "b1", "b2", "b3", "b4", "b5", "after"];
    assert_eq!(names, expected);
    assert_eq!(ordinals, (1..=9).collect::<Vec<_>>());
}

/// Values that structured clone takes, and that have no JSON or too much of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_without_json_does_not_hide_the_rest() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let new = json!([{"id": "a", "params": {"kind": "hostile"}}]);
    fleet.post(&node, JOBS, new).await;
    let run = fleet.reaches(&node, "a", "errored").await;
    assert_eq!(run["error"]["message"], "no \u{fffd}");
    let page = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    let steps = page["steps"].as_array().unwrap();
    let step = |name: &str| steps.iter().find(|step| step["name"] == name).unwrap();
    assert_eq!(steps.len(), 7);
    let half = json!({"k\u{fffd}": "ok \u{fffd}"});
    assert_eq!(step("half")["output"], half);
    for name in ["circle", "twice"] {
        assert_eq!(step(name)["status"], "completed", "{name}");
        assert_eq!(step(name)["output"], Value::Null, "{name}");
        assert!(step(name)["output_omitted"].is_string(), "{name}");
    }
    let bytes = json!({"type": "Uint8Array", "base64": "AQL/"});
    assert_eq!(step("bytes")["output"], bytes);
    let large = step("large")["output"]["base64"].as_str().unwrap();
    assert_eq!(large.len(), ((1_usize << 20) - 100).div_ceil(3) * 4);
    assert_eq!(step("wrong")["error"]["message"], "no \u{fffd}");
}

/// The bucket refuses the writes of runs at rest, and what was asked of them is not kept. No
/// answer says that it is done, and the list does not tell what the runs do not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_not_proven_is_not_told() {
    let fleet = Fleet::deployed().await;
    let env = [
        ("CELLD_DURABILITY", "bucket"),
        ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "1"),
    ];
    let node = fleet.node_with("node", &env).await;
    let runs = ["deleted", "ended", "resumed", "again"];
    for id in runs {
        let kind = if id == "again" { "quick" } else { "event" };
        let new = json!([{"id": id, "params": {"kind": kind}}]);
        assert_eq!(fleet.post(&node, JOBS, new).await.0, 200);
        if kind == "event" {
            fleet.reaches(&node, id, "waiting").await;
            let path = format!("{JOBS}/{id}/pause");
            assert_eq!(fleet.post(&node, &path, Value::Null).await.0, 200);
            fleet.reaches(&node, id, "paused").await;
        } else {
            fleet.reaches(&node, id, "complete").await;
        }
    }
    let cells = runs.map(|id| {
        let (scope, _) = celld::engine_api::workflow_cell("flows", "jobs", Some(id));
        format!("cells/{scope}")
    });
    fleet.s3.misbehave(move |call| {
        match call.is_class_a() && cells.iter().any(|cell| call.key.starts_with(cell)) {
            true => s3::Fault::Refuse,
            false => s3::Fault::None,
        }
    });
    for (method, path) in [
        (Method::DELETE, "deleted"),
        (Method::POST, "ended/terminate"),
        (Method::POST, "resumed/resume"),
        (Method::POST, "again/restart"),
    ] {
        let path = format!("{JOBS}/{path}");
        let (status, body) = fleet.ask(&node, method, &path, Value::Null).await;
        assert_eq!(
            (status, &body["state"]),
            (502, &json!("unknown")),
            "{path}: {body}"
        );
    }
    fleet.s3.behave();
    let deadline = Instant::now() + Duration::from_secs(60);
    for id in runs {
        loop {
            let path = format!("{JOBS}/{id}");
            let (status, run) = fleet.ask(&node, Method::GET, &path, Value::Null).await;
            let listed = fleet.listed(&node, id).await;
            let same = match status {
                200 => listed.as_deref() == run["status"].as_str(),
                404 => listed.is_none(),
                _ => false,
            };
            if same {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{id}: {run}, listed as {listed:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

/// The only node is killed while runs work and wait. The next one goes on with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_dies_loses_no_run() {
    let fleet = Fleet::deployed().await;
    let mut first = fleet.node("node").await;
    let kind = |n: usize| ["busy", "event", "quick"][n % 3];
    let new: Vec<Value> = (0..12)
        .map(|n| json!({"id": format!("r{n}"), "params": {"kind": kind(n)}}))
        .collect();
    assert_eq!(fleet.post(&first, JOBS, new.into()).await.0, 200);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    first._process.kill().await.unwrap();
    let node = fleet.node("node").await;
    let began = Instant::now();
    for n in 0..12 {
        let status = if kind(n) == "event" {
            "waiting"
        } else {
            "complete"
        };
        loop {
            let path = format!("{JOBS}/r{n}");
            let (code, run) = fleet.ask(&node, Method::GET, &path, Value::Null).await;
            let listed = match code {
                200 => fleet.listed(&node, &format!("r{n}")).await,
                _ => None,
            };
            if run["status"] == status && listed.as_deref() == Some(status) {
                break;
            }
            assert!(
                began.elapsed() < Duration::from_secs(120),
                "r{n}: {run}, {listed:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    // Each step of a run has ended once.
    let steps = fleet.get(&node, &format!("{JOBS}/r0/steps")).await;
    let steps = steps["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 21);
    assert!(
        steps.iter().all(|step| step["status"] == "completed"),
        "{steps:?}"
    );
}

/// The bucket takes no write of the list, as when its node is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_do_not_wait_for_their_list() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    fleet.post(&node, JOBS, json!([{"id": "before"}])).await;
    fleet.reaches(&node, "before", "complete").await;
    let (list, _) = celld::engine_api::workflow_cell("flows", "jobs", None);
    let list = format!("cells/{list}");
    fleet.s3.misbehave(
        move |call| match call.is_class_a() && call.key.starts_with(&list) {
            true => s3::Fault::Refuse,
            false => s3::Fault::None,
        },
    );
    let began = Instant::now();
    let new: Vec<Value> = (0..20).map(|n| json!({"id": format!("r{n}")})).collect();
    assert_eq!(fleet.post(&node, JOBS, new.into()).await.0, 200);
    for n in 0..20 {
        let path = format!("{JOBS}/r{n}");
        while fleet.get(&node, &path).await["status"] != "complete" {
            assert!(
                began.elapsed() < Duration::from_secs(10),
                "r{n} waits for the list"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    eprintln!("20 runs without their list: {:?}", began.elapsed());
    // Two are deleted before their rows are written, and one of them runs again.
    assert_eq!(fleet.public(&node, "/delete/r3").await.0, 200);
    let path = format!("{JOBS}/r4");
    assert_eq!(
        fleet.ask(&node, Method::DELETE, &path, Value::Null).await.0,
        200
    );
    let again = json!([{"id": "r4", "params": {"kind": "long"}}]);
    assert_eq!(
        fleet.post(&node, JOBS, again).await.1["runs"][0]["created"],
        true
    );
    fleet.s3.behave();
    let deadline = Instant::now() + Duration::from_secs(200);
    loop {
        let page = fleet.get(&node, &format!("{JOBS}?status=complete")).await;
        if page["runs"].as_array().unwrap().len() == 19 {
            break;
        }
        assert!(Instant::now() < deadline, "{page}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    fleet.reaches(&node, "r4", "waiting").await;
    // The last alarm rings two minutes after the last silence.
    tokio::time::sleep(Duration::from_secs(120).saturating_sub(began.elapsed())).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let page = fleet.get(&node, &format!("{JOBS}?limit=1000")).await;
    let found = ids(&page);
    // Of the two lives of the one, the list has the second.
    assert_eq!(found.len(), 20, "{page}");
    assert!(!found.contains(&"r3"), "{page}");
}

/// What the list costs. Run it by hand, also on the version before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement"]
async fn a_thousand_runs_together() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    fleet.s3.take_calls();
    let began = Instant::now();
    let (_, created) = fleet.public(&node, "/many/1000").await;
    loop {
        let calls = fleet.s3.take_calls();
        let (list, _) = celld::engine_api::workflow_cell("flows", "jobs", None);
        let of_list = calls.iter().filter(|call| call.key.contains(&list));
        eprintln!(
            "{:?}: {} calls that write, {} of the list",
            began.elapsed(),
            calls.iter().filter(|call| call.is_class_a()).count(),
            of_list.filter(|call| call.is_class_a()).count(),
        );
        let page = fleet
            .get(&node, &format!("{JOBS}?status=complete&limit=1000"))
            .await;
        if page["runs"].as_array().unwrap().len() == 1000 {
            break;
        }
        assert!(began.elapsed() < Duration::from_secs(300));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eprintln!(
        "created in {created} ms, all done and listed in {:?}",
        began.elapsed()
    );
    let began = Instant::now();
    fleet.get(&node, &format!("{JOBS}?limit=100")).await;
    eprintln!("a page of 100 in {:?}", began.elapsed());
}
