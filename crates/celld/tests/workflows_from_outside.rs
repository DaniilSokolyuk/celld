// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `/data/workflows/…` on the internal listener, against real nodes and their bucket.

use std::process::Stdio;
use std::time::{Duration, Instant};

use reqwest::Method;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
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
    if (event.instanceId.startsWith("payload")) return { payload: event.payload };
    const first = await step.do("first", async ({ attempt }) => {
      if (kind === "again" && attempt === 1) throw new Error("not yet");
      return { n: 1, attempt };
    });
    if (kind === "tries") {
      const until = (last) => async ({ attempt }) => {
        if (attempt < last) throw new Error("no " + attempt);
      };
      await step.do("some", { retries: { limit: 5, delay: 100, backoff: "constant" } }, until(3));
      await step.do("none", { retries: { limit: 1, delay: () => 100 } }, until(9));
    }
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
    if (kind === "years") await step.sleep("nap", event.payload.for);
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
  if (what === "binding") {
    const text = async (call) => {
      try { return await call(); } catch (error) { return error.message; }
    };
    const create = (options) => text(async () => (await env.JOBS.create(options)).id);
    const batch = (options) => text(async () => {
      const made = await env.JOBS.createBatch(options);
      const ids = (instances) => instances.map(({ id }) => id);
      return Array.isArray(made) ? ids(made) : { created: ids(made.created), errors: made.errors };
    });
    const large = "x".repeat(1 << 20);
    return Response.json({
      made: await create({ id: "taken" }),
      again: await create({ id: "taken" }),
      wrong: await create({ id: "a b" }),
      number: await create({ id: 5 }),
      retention: await create({ id: "a b", retention: { successRetention: "x" } }),
      large: await create({ params: large }),
      nothing: (await create(null)).length,
      payload: await create({ id: "payload" }),
      payloadNull: await create({ id: "payload-null", params: null }),
      instances: await batch({ instances: [
        { id: "one" }, { id: "taken" }, { id: "one" }, { id: "function", params: () => {} },
        { id: "taken-too", params: large }, { id: "two", params: 1 },
      ] }),
      takenFirst: await batch({ instances: [{ id: "taken", params: () => {} }] }),
      count: (await batch({ count: 3, params: { a: 1 } })).created.length,
      countFunction: (await batch({ count: 2, params: () => {} })).errors.map(({ code }) => code),
      array: await batch([{ id: "three" }, { id: "taken" }, { id: "f", params: () => {} }]),
      arrayLarge: await batch([{ id: "never" }, { id: "l", params: large }]),
      wrongId: await batch({ instances: [{ id: "never" }, { id: "a b" }] }),
      bodyFirst: await batch({ instances: [{ id: "a b" }, { id: 5 }] }),
      both: await batch({ count: 1, instances: [{}] }),
      zero: await batch({ count: 0 }),
      many: await batch({ count: 101 }),
      empty: await batch({ instances: [] }),
      unknown: await text(async () => (await env.JOBS.get("never")).id),
    });
  }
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

const JOBS: &str = "/data/workflows/flows/jobs/instances";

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
        let mut command =
            Command::new(std::env::var("MEASURED").unwrap_or(env!("CARGO_BIN_EXE_celld").into()));
        command
            .current_dir(self.root.path())
            .args(args)
            .args(["--bucket", s3::BUCKET])
            .env_clear()
            .env("CELLD_WATCH", self.root.path().join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_MAX_RSS_MB", "0")
            .env("CELLD_DATA_TOKEN_FILE", self.root.path().join("token"))
            .env("RUST_LOG", "error,cell_console=info")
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
        // What the runs and celld say of them helps to understand a failure.
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                eprintln!("{line}");
            }
        });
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

    /// Create runs, which must all be new.
    async fn create(&self, node: &Node, new: Value) {
        let count = new.as_array().unwrap().len();
        let (status, made) = self.post(node, &format!("{JOBS}/batch"), new).await;
        assert_eq!(status, 200, "{made}");
        let made = made["created"].as_array().unwrap().len();
        assert_eq!(made, count);
    }

    /// `pause`, `resume`, `terminate`, or `restart` with a step.
    async fn change(&self, node: &Node, id: &str, status: &str, from: Value) -> (u16, Value) {
        let mut body = json!({ "status": status });
        if !from.is_null() {
            body["from"] = from;
        }
        let path = format!("{JOBS}/{id}/status");
        self.ask(node, Method::PATCH, &path, body).await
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
            // Another Workflow can be about to create it.
            let path = format!("{JOBS}/{id}");
            let (_, run) = self.ask(node, Method::GET, &path, Value::Null).await;
            let listed = self.listed(node, id).await;
            if run["status"] == status && listed.as_deref() == Some(status) {
                return run;
            }
            assert!(Instant::now() < deadline, "{run}, listed as {listed:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn listed(&self, node: &Node, id: &str) -> Option<String> {
        let runs = self.all(node, "").await;
        let run = runs.iter().find(|run| run["id"] == id)?;
        Some(run["status"].as_str().unwrap().to_owned())
    }

    /// The runs of all pages of the list, with this option, as `&status=…`.
    async fn all(&self, node: &Node, option: &str) -> Vec<Value> {
        let (mut runs, mut cursor) = (Vec::new(), String::new());
        loop {
            let path = format!("{JOBS}?per_page=100{option}{cursor}");
            let mut page = self.get(node, &path).await;
            runs.append(page["instances"].as_array_mut().unwrap());
            match page["cursor"].as_str() {
                Some(next) => cursor = format!("&cursor={next}"),
                None => return runs,
            }
        }
    }
}

fn ids(page: &Value) -> Vec<&str> {
    let runs = page["instances"].as_array().unwrap().iter();
    runs.map(|run| run["id"].as_str().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_plane_drives_a_run() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let empty = json!({"instances": [], "cursor": null, "complete_since": null});
    assert_eq!(fleet.get(&node, JOBS).await, empty);

    let new = json!([
        {"instance_id": "a", "params": {"kind": "event"}},
        {"instance_id": "failed", "params": {"kind": "fail"}},
        {"instance_id": "long", "params": {"kind": "long"}}
    ]);
    fleet.create(&node, new).await;
    // An id that is taken is an error of its own, and the rest of the batch begins.
    let (status, refused) = fleet.post(&node, JOBS, json!({"instance_id": "a"})).await;
    assert_eq!(status, 409, "{refused}");
    assert_eq!(refused["code"], "instance.already_exists");
    let new = json!([{"instance_id": "a"}, {}, {"instance_id": "b"}, {"instance_id": "b"}]);
    let (status, made) = fleet.post(&node, &format!("{JOBS}/batch"), new).await;
    assert_eq!(status, 200, "{made}");
    assert_eq!(made["created"].as_array().unwrap().len(), 2, "{made}");
    assert_eq!(made["created"][1], json!({"id": "b", "status": "queued"}));
    let errors = made["errors"].as_array().unwrap().iter();
    let errors: Vec<_> = errors
        .map(|error| json!([error["index"], error["id"], error["code"]]))
        .collect();
    let expected = [
        json!([0, "a", "instance.already_exists"]),
        json!([3, "b", "instance.duplicate_in_batch"]),
    ];
    assert_eq!(errors, expected);
    let own = made["created"][0]["id"].as_str().unwrap().to_owned();
    assert_eq!(own.len(), 36, "{own}");
    let own = fleet.reaches(&node, &own, "complete").await;
    // Without parameters a run gets an empty object, as on Cloudflare.
    assert_eq!(own["params"], json!({}));
    assert_eq!(own["trigger"], json!({"source": "api"}));
    assert_eq!(
        (&own["success"], &own["step_count"]),
        (&json!(true), &json!(1))
    );

    let failed = fleet.reaches(&node, "failed", "errored").await;
    assert_eq!(failed["error"]["message"], "as asked");
    assert_eq!(
        (&failed["success"], &failed["output"]),
        (&json!(false), &Value::Null)
    );

    // Each state that a run can be brought into, and each that forbids it.
    let act = |status: &'static str, from: Value| fleet.change(&node, "a", status, from);
    let events = format!("{JOBS}/a/events/word");
    let word = json!({"said": "hello"});
    fleet.reaches(&node, "a", "waiting").await;
    let (_, paused) = act("pause", Value::Null).await;
    assert_eq!(paused["status"], "paused");
    assert!(paused["timestamp"].as_str().unwrap().ends_with('Z'));
    fleet.reaches(&node, "a", "paused").await;
    assert_eq!(act("resume", Value::Null).await.0, 200);
    let waiting = fleet.reaches(&node, "a", "waiting").await;
    assert_eq!(
        (&waiting["success"], &waiting["end"]),
        (&Value::Null, &Value::Null)
    );
    let (status, refused) = act("resume", Value::Null).await;
    assert_eq!(
        (status, &refused["code"]),
        (409, &json!("instance.cannot_resume"))
    );
    assert_eq!(refused["status"], "waiting");
    assert_eq!(refused["state"], "not_run");
    let (status, sent) = fleet.post(&node, &events, word.clone()).await;
    assert_eq!((status, &sent["instanceId"]), (200, &json!("a")), "{sent}");
    let done = fleet.reaches(&node, "a", "complete").await;
    assert_eq!(done["output"], json!({"got": word}));
    assert_eq!(done["params"], json!({"kind": "event"}));
    let times = ["queued", "start", "end"].map(|time| done[time].as_str().unwrap());
    assert!(times.is_sorted(), "{times:?}");
    // The binding of Cloudflare says nothing of a pause that comes too late.
    let (status, late) = act("pause", Value::Null).await;
    assert_eq!((status, &late["status"]), (200, &json!("complete")));
    let (status, refused) = act("terminate", Value::Null).await;
    assert_eq!(
        (status, &refused["code"]),
        (409, &json!("instance.cannot_terminate"))
    );
    let (status, refused) = fleet.post(&node, &events, word.clone()).await;
    assert_eq!(
        (status, &refused["code"]),
        (409, &json!("instance.cannot_send_event"))
    );

    let page = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    let steps = page["steps"].as_array().unwrap();
    assert_eq!((steps.len(), &page["complete"]), (2, &json!(true)));
    assert_eq!(
        (&steps[0]["name"], &steps[0]["type"]),
        (&json!("first-1"), &json!("step"))
    );
    assert_eq!(steps[0]["success"], true);
    assert_eq!(steps[0]["output"], json!({"n": 1, "attempt": 1}));
    let config = json!({
        "retries": {"limit": 5, "delay": 10000, "backoff": "exponential"},
        "timeout": "10 minutes",
    });
    assert_eq!(steps[0]["config"], config);
    let attempts = steps[0]["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        (&attempts[0]["success"], &attempts[0]["error"]),
        (&json!(true), &Value::Null)
    );
    assert_eq!(
        (&steps[1]["name"], &steps[1]["type"]),
        (&json!("word-1"), &json!("waitForEvent"))
    );
    assert_eq!(
        (&steps[1]["event_type"], &steps[1]["finished"]),
        (&json!("word"), &json!(true))
    );
    assert_eq!(steps[1]["output"]["payload"], word);
    assert!(steps
        .iter()
        .all(|step| step["end"].as_str() >= step["start"].as_str() && step["start"].is_string()));
    for (order, names) in [
        ("asc", ["first-1", "word-1"]),
        ("desc", ["word-1", "first-1"]),
    ] {
        let path = format!("{JOBS}/a/steps?per_page=1&order={order}");
        let page = fleet.get(&node, &path).await;
        assert_eq!(page["steps"][0]["name"], names[0]);
        let next = fleet
            .get(&node, &format!("{path}&cursor={}", page["cursor"]))
            .await;
        assert_eq!(next["steps"][0]["name"], names[1], "{next}");
        assert_eq!(next["cursor"], Value::Null);
    }
    let steps = fleet.get(&node, &format!("{JOBS}/long/steps")).await;
    let nap = &steps["steps"][1];
    assert_eq!(
        (&nap["type"], &nap["finished"]),
        (&json!("sleep"), &json!(false))
    );
    assert!(nap["end"].as_str() > nap["start"].as_str(), "{nap}");

    // A restart that is refused leaves the list as it was.
    let nowhere = json!({"name": "nowhere", "type": "do"});
    let (status, refused) = act("restart", nowhere).await;
    assert_eq!(
        (status, &refused["code"]),
        (409, &json!("instance.cannot_restart"))
    );
    assert_eq!(fleet.listed(&node, "a").await.as_deref(), Some("complete"));

    // From the second step on: the first one keeps its result.
    let from = json!({"name": "word", "type": "waitForEvent"});
    assert_eq!(act("restart", from).await.0, 200);
    let waiting = fleet.reaches(&node, "a", "waiting").await;
    assert_eq!(waiting["end"], Value::Null, "{waiting}");
    assert!(
        waiting["start"].as_str() > done["start"].as_str(),
        "{waiting}"
    );
    let steps = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    assert_eq!(steps["steps"][0]["output"], json!({"n": 1, "attempt": 1}));
    assert_eq!(
        (&steps["steps"][1]["finished"], &steps["complete"]),
        (&json!(false), &json!(true))
    );
    assert_eq!(
        act("terminate", Value::Null).await.1["status"],
        "terminated"
    );
    fleet.reaches(&node, "a", "terminated").await;

    // What is not there stays that way.
    let unknown = format!("{JOBS}/nobody");
    let pause = json!({"status": "pause"});
    for (method, path, body) in [
        (Method::GET, unknown.clone(), Value::Null),
        (Method::GET, format!("{unknown}/steps"), Value::Null),
        (Method::PATCH, format!("{unknown}/status"), pause),
        (Method::DELETE, unknown, Value::Null),
    ] {
        let (status, body) = fleet.ask(&node, method, &path, body).await;
        assert_eq!(
            (status, &body["code"]),
            (404, &json!("instance.not_found")),
            "{path}"
        );
    }
    let (scope, _) = celld::engine_api::workflow_cell("flows", "jobs", Some("nobody"));
    assert_eq!(fleet.s3.keys(&format!("cells/{scope}")), [""; 0]);
    let other = "/data/workflows/flows/nothing/instances";
    let (status, body) = fleet.ask(&node, Method::GET, other, Value::Null).await;
    assert_eq!((status, &body["code"]), (404, &json!("workflow.not_found")));
    // One that is wrong keeps the whole batch from being created.
    let batch = format!("{JOBS}/batch");
    for (wrong, code) in [
        (json!([]), "body"),
        (json!({}), "body"),
        (
            json!([{"instance_id": "never"}, {"instance_id": "a b"}]),
            "instance.invalid_id",
        ),
        (json!([{"instance_id": "never"}, {"id": "a"}]), "body"),
        (
            json!([{"instance_id": "never"}, {"instance_retention": {"success_retention": "x"}}]),
            "body",
        ),
    ] {
        let (status, body) = fleet.post(&node, &batch, wrong.clone()).await;
        assert_eq!(
            (status, &body["code"]),
            (400, &json!(code)),
            "{wrong}: {body}"
        );
    }
    assert_eq!(fleet.listed(&node, "never").await, None);
    let rollback = json!({"status": "terminate", "rollback": true});
    let long = format!("{JOBS}/long");
    let (status, _) = fleet
        .ask(&node, Method::PATCH, &format!("{long}/status"), rollback)
        .await;
    assert_eq!(status, 400);
    for wrong in [
        "status=done",
        "per_page=0",
        "per_page=101",
        "cursor=x",
        "date_start=x",
        "date_start=2026-01-02T00:00:00Z&date_end=2026-01-01T00:00:00Z",
        "direction=up",
    ] {
        let path = format!("{JOBS}?{wrong}");
        let (status, body) = fleet.ask(&node, Method::GET, &path, Value::Null).await;
        assert_eq!((status, &body["code"]), (400, &json!("body")), "{wrong}");
    }

    // Deleted runs leave the list. An id that comes twice has two answers.
    let path = format!("{JOBS}/batch/delete");
    let wrong = json!({"instances": ["a", "a b"]});
    let (status, refused) = fleet.post(&node, &path, wrong).await;
    assert_eq!(
        (status, &refused["code"]),
        (400, &json!("instance.invalid_id"))
    );
    let both = json!({"instances": ["a", "nobody", "a"]});
    let (_, gone) = fleet.post(&node, &path, both).await;
    assert_eq!(gone["deleted"], json!([{"id": "a"}, {"id": "a"}]));
    assert_eq!(gone["errors"][0]["code"], "instance.not_found");
    assert_eq!(fleet.listed(&node, "a").await, None);
    let (status, gone) = fleet.ask(&node, Method::DELETE, &long, Value::Null).await;
    assert_eq!(
        (status, &gone["instanceId"]),
        (200, &json!("long")),
        "{gone}"
    );
    assert_eq!(fleet.listed(&node, "long").await, None);
    // How long the state stays is the choice of who creates the run.
    let again = json!({
        "instance_id": "a", "instance_retention": {"success_retention": "2 seconds"},
    });
    assert_eq!(fleet.post(&node, JOBS, again).await.0, 200);
    let deadline = Instant::now() + Duration::from_secs(30);
    while fleet.listed(&node, "a").await.is_some()
        || fleet
            .ask(&node, Method::GET, &format!("{JOBS}/a"), Value::Null)
            .await
            .0
            != 404
    {
        assert!(Instant::now() < deadline, "the run stays");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Each attempt of a step is there with its own error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_shows_its_attempts() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let new = json!([{"instance_id": "a", "params": {"kind": "tries"}}]);
    fleet.create(&node, new).await;
    fleet.reaches(&node, "a", "errored").await;
    let page = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    let shown = |step: &Value| -> Vec<Value> {
        let attempts = step["attempts"].as_array().unwrap().iter();
        attempts
            .map(|attempt| json!([attempt["success"], attempt["error"]["message"]]))
            .collect()
    };
    let steps = page["steps"].as_array().unwrap();
    assert_eq!(steps[1]["success"], true);
    let expected = [
        json!([false, "no 1"]),
        json!([false, "no 2"]),
        json!([true, null]),
    ];
    assert_eq!(shown(&steps[1]), expected);
    assert_eq!(steps[2]["success"], false);
    assert_eq!(steps[2]["config"]["retries"]["delay"], "[dynamic]");
    assert_eq!(
        shown(&steps[2]),
        [json!([false, "no 1"]), json!([false, "no 2"])]
    );
    let attempts = steps[1]["attempts"].as_array().unwrap();
    assert!(attempts[0]["end"].as_str() <= attempts[1]["start"].as_str());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_list_has_every_run_in_pages() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let since = fleet.public(&owner, "/make/by-another").await;
    assert_eq!(since.0, 200, "{since:?}");
    fleet.reaches(&owner, "by-another", "complete").await;
    let first = fleet.get(&owner, &format!("{JOBS}/by-another")).await["queued"].clone();
    let first = first.as_str().unwrap();
    for n in 0..24 {
        let kind = if n % 4 == 0 { "long" } else { "quick" };
        let run = json!([{"instance_id": format!("r{n:02}"), "params": {"kind": kind}}]);
        fleet.create(&owner, run).await;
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
        let page = fleet
            .get(&node, &format!("{JOBS}?per_page=10{cursor}"))
            .await;
        assert!(page["complete_since"].is_string(), "{page}");
        found.extend(ids(&page).iter().map(|id| id.to_string()));
        match page["cursor"].as_str() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    // Two of one millisecond stand in the order of their ids.
    assert_eq!(found, expected);
    let waiting = fleet
        .get(&node, &format!("{JOBS}?status=waiting&per_page=3"))
        .await;
    assert_eq!(ids(&waiting), ["r20", "r16", "r12"]);
    let cursor = waiting["cursor"].as_str().unwrap();
    let rest = format!("{JOBS}?status=waiting&per_page=3&cursor={cursor}");
    let rest = fleet.get(&node, &rest).await;
    assert_eq!(
        (ids(&rest), &rest["cursor"]),
        (vec!["r08", "r04", "r00"], &Value::Null)
    );
    let oldest = fleet.get(&node, &format!("{JOBS}?date_end={first}")).await;
    assert_eq!(ids(&oldest), ["by-another"]);
    let row = &oldest["instances"][0];
    assert_eq!(row["created_on"], first);
    let times = ["created_on", "started_on", "ended_on"].map(|time| row[time].as_str());
    assert!(times.is_sorted() && times[0].is_some(), "{row}");
    assert_eq!(row["modified_on"], row["ended_on"]);
    // The other way round, from the second one on.
    let up = format!("{JOBS}?direction=asc&per_page=2");
    let page = fleet.get(&node, &up).await;
    assert_eq!(ids(&page), ["by-another", "r00"]);
    let cursor = page["cursor"].as_str().unwrap();
    let page = fleet.get(&node, &format!("{up}&cursor={cursor}")).await;
    assert_eq!(ids(&page), ["r01", "r02"]);
    // The one that a Workflow has created was not created from outside.
    let run = fleet.get(&node, &format!("{JOBS}/by-another")).await;
    assert_eq!(run["trigger"], json!({"source": "binding"}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn odd_names_and_values() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    // Names of actions and prototypes are ids like others.
    let odd = [
        "batch",
        "status",
        "steps",
        "constructor",
        "__proto__",
        "0",
        "_",
        &"a".repeat(100),
    ];
    let new: Vec<Value> = odd.iter().map(|id| json!({"instance_id": id})).collect();
    fleet.create(&node, new.into()).await;
    for id in odd {
        fleet.reaches(&node, id, "complete").await;
    }
    for id in ["a%2Fb", "-a", "a.b", "%C3%A4", "a%20b", &"a".repeat(101)] {
        let path = format!("{JOBS}/{id}");
        let (status, body) = fleet.ask(&node, Method::GET, &path, Value::Null).await;
        assert_eq!(
            (status, &body["code"]),
            (404, &json!("instance.not_found")),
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
        let new = json!([{"instance_id": id, "params": params}]);
        fleet.create(&node, new).await;
        assert_eq!(
            fleet.reaches(&node, id, "complete").await["output"],
            params,
            "{id}"
        );
    }
    let values = json!([{"instance_id": "values", "params": {"kind": "values"}}]);
    fleet.create(&node, values).await;
    let values = fleet.reaches(&node, "values", "complete").await;
    let expected = json!({
        "big": "9223372036854775808", "at": "1970-01-01T00:00:00.000Z", "map": {}, "null": null,
    });
    assert_eq!(values["output"], expected);
    let steps = fleet.get(&node, &format!("{JOBS}/values/steps")).await;
    assert_eq!(
        steps["steps"][1]["name"],
        "a \"step\" with \u{2028} and ä-1"
    );

    // Parameters over 1 MiB are refused, and leave no run behind.
    let large = json!({"instance_id": "large", "params": "x".repeat(1 << 20)});
    let (status, refused) = fleet.post(&node, JOBS, large).await;
    assert_eq!(
        (status, &refused["code"]),
        (400, &json!("body")),
        "{refused}"
    );
    let path = format!("{JOBS}/large");
    assert_eq!(
        fleet.ask(&node, Method::GET, &path, Value::Null).await.0,
        404
    );
    // A body over the limit is refused by its length, before it is sent.
    let address = node.internal.strip_prefix("http://").unwrap();
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let length = 9 << 20;
    let head = format!(
        "POST {JOBS} HTTP/1.1\r\nhost: a\r\nauthorization: Bearer token\r\n\
         content-length: {length}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut line = String::new();
    let mut answer = BufReader::new(stream);
    answer.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("HTTP/1.1 413 "), "{line}");

    // Twelve steps of one name with a result of 1 MB each come in pages of about 4 MiB.
    let new = json!([{"instance_id": "many", "params": {"kind": "steps"}}]);
    fleet.create(&node, new).await;
    fleet.reaches(&node, "many", "complete").await;
    let (mut names, mut pages, mut cursor) = (Vec::new(), 0, String::new());
    loop {
        let page = fleet
            .get(&node, &format!("{JOBS}/many/steps?per_page=1000{cursor}"))
            .await;
        assert!(page.to_string().len() < 6 << 20);
        let steps = page["steps"].as_array().unwrap();
        names.extend(
            steps
                .iter()
                .map(|step| step["name"].as_str().unwrap().to_owned()),
        );
        pages += 1;
        match page["cursor"].as_u64() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    let mut expected = vec!["first-1".to_owned()];
    expected.extend((1..=12).map(|count| format!("same name-{count}")));
    assert_eq!(names, expected);
    assert!((3..=5).contains(&pages), "{pages}");

    // A state that is there already is no error, and of two at a time one creates the run.
    let new = json!([{"instance_id": "long", "params": {"kind": "long"}}]);
    fleet.create(&node, new).await;
    fleet.reaches(&node, "long", "waiting").await;
    for _ in 0..2 {
        let (status, paused) = fleet.change(&node, "long", "pause", Value::Null).await;
        assert_eq!((status, &paused["status"]), (200, &json!("paused")));
    }
    let twice = || fleet.post(&node, JOBS, json!({"instance_id": "twice"}));
    let (one, two) = tokio::join!(twice(), twice());
    let mut statuses = [one.0, two.0];
    statuses.sort();
    assert_eq!(statuses, [200, 409]);
}

/// After the sleep the replay counts its calls again, and a new step gets a number that one of
/// the other branch has had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn steps_of_two_branches_are_all_there() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let new = json!([{"instance_id": "a", "params": {"kind": "parallel"}}]);
    fleet.create(&node, new).await;
    fleet.reaches(&node, "a", "complete").await;
    let (mut names, mut cursor) = (Vec::new(), String::new());
    loop {
        let path = format!("{JOBS}/a/steps?per_page=2{cursor}");
        let page = fleet.get(&node, &path).await;
        for step in page["steps"].as_array().unwrap() {
            names.push(step["name"].as_str().unwrap().to_owned());
        }
        match page["cursor"].as_u64() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    let expected = ["first", "nap", "b0", "b1", "b2", "b3", "b4", "b5", "after"];
    assert_eq!(names, expected.map(|name| format!("{name}-1")));
    let run = fleet.get(&node, &format!("{JOBS}/a")).await;
    assert_eq!(run["step_count"], 9);
}

/// Values that structured clone takes, and that have no JSON or too much of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_without_json_does_not_hide_the_rest() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let new = json!([{"instance_id": "a", "params": {"kind": "hostile"}}]);
    fleet.create(&node, new).await;
    let run = fleet.reaches(&node, "a", "errored").await;
    assert_eq!(run["error"]["message"], "no \u{fffd}");
    let page = fleet.get(&node, &format!("{JOBS}/a/steps")).await;
    let steps = page["steps"].as_array().unwrap();
    let step = |name: &str| {
        let name = format!("{name}-1");
        steps.iter().find(|step| step["name"] == name).unwrap()
    };
    assert_eq!(steps.len(), 7);
    let half = json!({"k\u{fffd}": "ok \u{fffd}"});
    assert_eq!(step("half")["output"], half);
    for name in ["circle", "twice"] {
        assert_eq!(step(name)["success"], true, "{name}");
        assert_eq!(step(name)["output"], Value::Null, "{name}");
        assert!(step(name)["output_omitted"].is_string(), "{name}");
    }
    let bytes = json!({"type": "Uint8Array", "base64": "AQL/"});
    assert_eq!(step("bytes")["output"], bytes);
    let large = step("large")["output"]["base64"].as_str().unwrap();
    assert_eq!(large.len(), ((1_usize << 20) - 100).div_ceil(3) * 4);
    assert_eq!(
        step("wrong")["attempts"][0]["error"]["message"],
        "no \u{fffd}"
    );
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
        let new = json!([{"instance_id": id, "params": {"kind": kind}}]);
        fleet.create(&node, new).await;
        if kind == "event" {
            fleet.reaches(&node, id, "waiting").await;
            let paused = fleet.change(&node, id, "pause", Value::Null).await;
            assert_eq!(paused.0, 200);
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
    for (id, action) in [
        ("deleted", "delete"),
        ("ended", "terminate"),
        ("resumed", "resume"),
        ("again", "restart"),
    ] {
        let path = format!("{JOBS}/{id}");
        let (status, body) = match action {
            "delete" => fleet.ask(&node, Method::DELETE, &path, Value::Null).await,
            action => fleet.change(&node, id, action, Value::Null).await,
        };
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
        .map(|n| json!({"instance_id": format!("r{n}"), "params": {"kind": kind(n)}}))
        .collect();
    fleet.create(&first, new.into()).await;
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
        steps.iter().all(|step| step["success"] == true),
        "{steps:?}"
    );
}

/// The list misses its time once. What it did not hear then it has soon after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_was_slow_is_right_soon() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    fleet
        .create(&node, json!([{"instance_id": "before"}]))
        .await;
    fleet.reaches(&node, "before", "complete").await;
    let (list, _) = celld::engine_api::workflow_cell("flows", "jobs", None);
    let list = format!("cells/{list}");
    fleet.s3.misbehave(
        move |call| match call.is_class_a() && call.key.starts_with(&list) {
            true => s3::Fault::Refuse,
            false => s3::Fault::None,
        },
    );
    let new = json!([{"instance_id": "a", "params": {"kind": "long"}}]);
    fleet.create(&node, new).await;
    let path = format!("{JOBS}/a");
    while fleet.get(&node, &path).await["status"] != "waiting" {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    fleet.s3.behave();
    // The next one does not ask a list that has just been silent.
    let new = json!([{"instance_id": "b", "params": {"kind": "long"}}]);
    fleet.create(&node, new).await;
    let began = Instant::now();
    fleet.reaches(&node, "b", "waiting").await;
    fleet.reaches(&node, "a", "waiting").await;
    eprintln!("the row came after {:?}", began.elapsed());
}

/// The bucket takes no write of the list, as when its node is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_do_not_wait_for_their_list() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    fleet
        .create(&node, json!([{"instance_id": "before"}]))
        .await;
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
    let new: Vec<Value> = (0..20)
        .map(|n| json!({"instance_id": format!("r{n}")}))
        .collect();
    fleet.create(&node, new.into()).await;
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
    let again = json!([{"instance_id": "r4", "params": {"kind": "long"}}]);
    fleet.create(&node, again).await;
    fleet.s3.behave();
    let deadline = Instant::now() + Duration::from_secs(200);
    loop {
        let page = fleet.get(&node, &format!("{JOBS}?status=complete")).await;
        if page["instances"].as_array().unwrap().len() == 19 {
            break;
        }
        assert!(Instant::now() < deadline, "{page}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    fleet.reaches(&node, "r4", "waiting").await;
    // The last alarm rings two minutes after the last silence.
    tokio::time::sleep(Duration::from_secs(120).saturating_sub(began.elapsed())).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let page = fleet.get(&node, &format!("{JOBS}?per_page=100")).await;
    let found = ids(&page);
    // Of the two lives of the one, the list has the second.
    assert_eq!(found.len(), 20, "{page}");
    assert!(!found.contains(&"r3"), "{page}");
}

/// The deployment does not load, and the node serves data only. It has the run, and does not
/// say that it is gone or that something can have happened to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_its_application_keeps_the_runs() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("node").await;
    let new = json!([{"instance_id": "a", "params": {"kind": "event"}}]);
    fleet.create(&node, new).await;
    fleet.reaches(&node, "a", "waiting").await;
    let stop = fleet.http.post(format!("{}/shutdown", node.internal));
    stop.send().await.unwrap();
    node._process.wait().await.unwrap();
    let source = fleet.root.path().join("index.js");
    std::fs::write(&source, "throw new Error('it does not load')").unwrap();
    let deployed = fleet.command("cli", &["deploy", "."]).output().await;
    assert!(deployed.unwrap().status.success());

    let often = [("CELLD_DEPLOY_POLL_S", "1")];
    let mut node = fleet.node_with("node", &often).await;
    let run = format!("{JOBS}/a");
    let pause = json!({"status": "pause"});
    for (method, path, body) in [
        (Method::GET, JOBS.to_owned(), Value::Null),
        (Method::GET, run.clone(), Value::Null),
        (Method::PATCH, format!("{run}/status"), pause),
        (Method::DELETE, run, Value::Null),
        (Method::POST, JOBS.to_owned(), json!({"instance_id": "b"})),
    ] {
        let (status, refused) = fleet.ask(&node, method, &path, body).await;
        assert_eq!(status, 503, "{path}: {refused}");
        assert_eq!(refused["code"], "no_application", "{path}");
        assert_eq!(refused["state"], "not_run", "{path}");
    }
    let other = "/data/workflows/flows/nothing/instances";
    let (status, _) = fleet.ask(&node, Method::GET, other, Value::Null).await;
    assert_eq!(status, 404);

    std::fs::write(source, WORKER).unwrap();
    let deployed = fleet.command("cli", &["deploy", "."]).output().await;
    assert!(deployed.unwrap().status.success());
    let left = tokio::time::timeout(Duration::from_secs(30), node._process.wait()).await;
    assert!(left.expect("the node stays").unwrap().success());
    let node = fleet.node("node").await;
    let run = fleet.reaches(&node, "a", "waiting").await;
    assert_eq!(run["params"], json!({"kind": "event"}));
    let path = format!("{JOBS}/b");
    let (status, _) = fleet.ask(&node, Method::GET, &path, Value::Null).await;
    assert_eq!(status, 404);
}

/// The binding of an application, which finds in it what the docs of Cloudflare promise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_binding_creates_as_on_cloudflare() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let (status, said) = fleet.public(&node, "/binding").await;
    assert_eq!(status, 200, "{said}");
    let said: Value = serde_json::from_str(&said).unwrap();
    // The words after the code are those of celld from before.
    let taken = "(instance.already_exists) instance \"taken\" already exists with status ";
    assert!(said["again"].as_str().unwrap().starts_with(taken), "{said}");
    for (case, start) in [
        ("wrong", "(instance.invalid_id) invalid instance id \"a b\""),
        ("number", "(body) "),
        ("retention", "(body) "),
        ("large", "(body) "),
        ("arrayLarge", "(body) "),
        ("wrongId", "(instance.invalid_id) "),
        ("bodyFirst", "(body) "),
        ("both", "(body) "),
        ("zero", "(body) "),
        ("many", "(body) "),
        ("empty", "(body) "),
    ] {
        let text = said[case]
            .as_str()
            .unwrap_or_else(|| panic!("{case}: {said}"));
        assert!(text.starts_with(start), "{case}: {text}");
    }
    let unknown = said["unknown"].as_str().unwrap();
    assert!(unknown.contains("instance does not exist"), "{unknown}");
    assert_eq!(said["nothing"], 36, "{said}");
    assert_eq!(
        said["instances"]["created"],
        json!(["one", "two"]),
        "{said}"
    );
    let error = |index: u8, id: &str, code: u16, name: &str| {
        let message = format!("workflows.api.error.{name}");
        json!({"index": index, "id": id, "code": code, "message": message})
    };
    let expected = [
        error(1, "taken", 10405, "instance.already_exists"),
        error(2, "one", 10415, "instance.duplicate_in_batch"),
        error(3, "function", 10002, "body"),
        error(4, "taken-too", 10002, "body"),
    ];
    assert_eq!(said["instances"]["errors"], json!(expected));
    let first = error(0, "taken", 10405, "instance.already_exists");
    assert_eq!(said["takenFirst"]["errors"], json!([first]));
    assert_eq!(said["count"], 3);
    assert_eq!(said["countFunction"], json!([10002, 10002]));
    assert_eq!(said["array"], json!(["three"]));

    for id in ["payload", "payload-null"] {
        let run = fleet.reaches(&node, id, "complete").await;
        assert_eq!(run["output"], json!({"payload": {}}), "{id}");
    }
    // Five years are the most of a sleep.
    for (id, time, status) in [
        ("five", "5 years", "waiting"),
        ("six", "6 years", "errored"),
    ] {
        let params = json!({"kind": "years", "for": time});
        let new = json!([{"instance_id": id, "params": params}]);
        fleet.create(&node, new).await;
        fleet.reaches(&node, id, status).await;
    }
}

/// What the list costs. Run it by hand, also on the version before, which has no list. `RUNS`
/// says how many, and `PAIR` that there is a second node. The time is that of the last write
/// for a run, whose key is in the bucket under `cells/` or in the log of the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement"]
async fn many_runs_together() {
    let runs = std::env::var("RUNS").map_or(1000, |runs| runs.parse().unwrap());
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let _second = match std::env::var("PAIR") {
        Ok(_) => Some(fleet.node("b").await),
        Err(_) => None,
    };
    fleet.public(&node, "/make/warm").await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    fleet.s3.take_calls();
    let began = Instant::now();
    let (_, created) = fleet.public(&node, &format!("/many/{runs}")).await;
    let answered = began.elapsed();
    // The writes of each second, by the first part of their key.
    let mut seconds: Vec<std::collections::BTreeMap<String, (u32, u64)>> = Vec::new();
    let mut quiet = 0;
    while quiet < 5 && began.elapsed() < Duration::from_secs(90) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let mut second = std::collections::BTreeMap::new();
        for call in fleet
            .s3
            .take_calls()
            .iter()
            .filter(|call| call.is_class_a())
        {
            let kind = call.key.split('/').next().unwrap_or_default().to_owned();
            let sum = second.entry(kind).or_insert((0, 0));
            *sum = (sum.0 + 1, sum.1 + call.bytes);
        }
        let of_runs: u32 = ["cells", "log"]
            .iter()
            .filter_map(|kind| second.get(*kind))
            .map(|sum| sum.0)
            .sum();
        // What a node writes at rest is a few calls each second.
        quiet = if of_runs < 5 { quiet + 1 } else { 0 };
        eprintln!("{:>5.1} s {second:?}", began.elapsed().as_secs_f32());
        seconds.push(second);
    }
    let mut total = std::collections::BTreeMap::new();
    for (kind, (calls, bytes)) in seconds.iter().flatten() {
        let sum = total.entry(kind).or_insert((0, 0));
        *sum = (sum.0 + calls, sum.1 + bytes);
    }
    eprintln!(
        "{runs} runs: created in {created} ms, answered in {answered:?}, at rest after {:?}, {total:?}",
        began.elapsed().saturating_sub(Duration::from_secs(quiet)),
    );
}
