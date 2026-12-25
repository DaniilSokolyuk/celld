// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `/data/kv`, `/data/queue` and `/data/r2` on the internal listener, against real nodes
//! and their bucket. The application reads what was written outside, and the reverse.

use std::process::Stdio;
use std::time::{Duration, Instant};

use base64::Engine as _;
use reqwest::Method;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

const CONFIG: &str = r#"{
  "name":"services", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "kv_namespaces":[{"binding":"KV","id":"sessions"}],
  "r2_buckets":[{"binding":"FILES","bucket_name":"files"}],
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[{"queue":"mail","dead_letter_queue":"lost","max_batch_timeout":0,"max_retries":0}]
  }
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const key = decodeURIComponent(url.pathname.slice(4));
    if (url.pathname.startsWith("/kv/")) {
      if (request.method === "PUT") {
        await env.KV.put(key, request.body, { metadata: { by: "app" } });
        return new Response("put");
      }
      const { value, metadata } = await env.KV.getWithMetadata(key, "arrayBuffer");
      const size = value === null ? null : value.byteLength;
      const first = value === null ? null : [...new Uint8Array(value.slice(0, 4))];
      return Response.json({ size, first, metadata });
    }
    if (url.pathname.startsWith("/r2/")) {
      if (request.method === "PUT") {
        const options = { customMetadata: { by: "app" } };
        return Response.json(await env.FILES.put(key, await request.arrayBuffer(), options));
      }
      const object = await env.FILES.get(key);
      const { size, httpMetadata, customMetadata } = object;
      return Response.json({ size, httpMetadata, customMetadata, text: (await object.text()).slice(0, 20) });
    }
    if (url.pathname === "/send") await env.JOBS.send({ from: "app" });
    return new Response("ok");
  },
  async queue(batch) {
    throw new Error("every message of this queue fails");
  },
};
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

struct Reply {
    status: u16,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> Value {
        let text = String::from_utf8_lossy(&self.body);
        serde_json::from_str(&text).unwrap_or_else(|_| panic!("{}: {text}", self.status))
    }

    fn header(&self, name: &str) -> &str {
        let value = self.headers.get(name);
        value.map_or("", |value| value.to_str().unwrap())
    }

    /// The status, the code and the state of an error.
    fn refusal(&self) -> (u16, String, String) {
        let body = self.json();
        let text = |name: &str| body[name].as_str().unwrap_or_default().to_owned();
        assert!(!text("error").is_empty(), "{body}");
        (self.status, text("code"), text("state"))
    }
}

fn refused(status: u16, code: &str) -> (u16, String, String) {
    (status, code.into(), "not_run".into())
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
        std::fs::write(fleet.root.path().join("token"), "secret").unwrap();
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
        command
            .args(["--listen", "127.0.0.1:0"])
            .env("CELLD_DATA_TOKEN_FILE", self.root.path().join("token"))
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
}

impl Node {
    fn request(&self, fleet: &Fleet, method: Method, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}/data/{path}", self.internal);
        fleet.http.request(method, url).bearer_auth("secret")
    }

    async fn ask(
        &self,
        fleet: &Fleet,
        method: Method,
        path: &str,
        body: impl Into<reqwest::Body>,
    ) -> Reply {
        reply(self.request(fleet, method, path).body(body)).await
    }

    async fn get(&self, fleet: &Fleet, path: &str) -> Reply {
        reply(self.request(fleet, Method::GET, path)).await
    }

    async fn post(&self, fleet: &Fleet, path: &str, body: Value) -> Reply {
        self.ask(fleet, Method::POST, path, body.to_string()).await
    }

    async fn app(&self, fleet: &Fleet, path: &str) -> Reply {
        reply(fleet.http.get(format!("{}{path}", self.public))).await
    }
}

async fn reply(request: reqwest::RequestBuilder) -> Reply {
    let reply = request.send().await.unwrap();
    Reply {
        status: reply.status().as_u16(),
        headers: reply.headers().clone(),
        body: reply.bytes().await.unwrap().to_vec(),
    }
}

fn bytes(size: usize) -> Vec<u8> {
    (0..size).map(|n| (n * 7 % 251) as u8).collect()
}

fn base64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// The body in chunks, so its length is not known before its end.
fn streamed(bytes: Vec<u8>) -> reqwest::Body {
    let chunks: Vec<_> = bytes
        .chunks(64 << 10)
        .map(|c| Ok::<_, std::io::Error>(c.to_vec()))
        .collect();
    reqwest::Body::wrap_stream(futures_util::stream::iter(chunks))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_outside_of_the_configuration_makes_nothing() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    for (path, code) in [
        ("kv/other/values/a", "no_such_namespace"),
        ("kv/", "no_such_namespace"),
        ("queue/other", "no_such_queue"),
        ("r2/other/objects/a", "no_such_bucket"),
    ] {
        assert_eq!(
            node.get(&fleet, path).await.refusal(),
            refused(404, code),
            "{path}"
        );
        let put = node.ask(&fleet, Method::PUT, path, "x").await;
        assert_eq!(put.refusal(), refused(404, code), "{path}");
    }
    assert_eq!(fleet.s3.keys("cells/__KvNamespace"), [""; 0]);
    assert_eq!(fleet.s3.keys("r2/"), [""; 0]);
    for path in [
        "kv/sessions/nothing",
        "queue/jobs/nothing",
        "r2/files/nothing",
    ] {
        assert_eq!(
            node.get(&fleet, path).await.refusal(),
            refused(404, "no_such_action")
        );
    }
    let anonymous = fleet
        .http
        .get(format!("{}/data/kv/sessions/keys", node.internal));
    assert_eq!(reply(anonymous).await.status, 401);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kv_value_is_the_same_from_outside_and_in_the_application() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    // The key makes the owner, and then the other node asks it.
    assert_eq!(
        owner.app(&fleet, "/kv/none").await.json()["size"],
        Value::Null
    );
    let other = fleet.node("other").await;

    for node in [&owner, &other] {
        for (key, size) in [("small/я", 5), ("empty", 0), ("large", 25 << 20)] {
            let value = bytes(size);
            let path = format!("kv/sessions/values/{}", key.replace('/', "%2F"));
            let put = node
                .request(&fleet, Method::PUT, &format!("{path}?expiration_ttl=3600"))
                .header("celld-metadata", r#"{"z":"\u044f","a":1.5}"#)
                .body(value.clone());
            let put = reply(put).await;
            assert_eq!(
                (put.status, put.json()),
                (200, json!({"ok": true})),
                "{key}"
            );

            let got = node.get(&fleet, &path).await;
            assert_eq!(got.status, 200, "{key}");
            assert!(got.body == value, "{key}: {} bytes", got.body.len());
            let metadata = json!({"z": "я", "a": 1.5});
            assert_eq!(
                serde_json::from_str::<Value>(got.header("celld-metadata")).unwrap(),
                metadata
            );
            let lives = got.header("celld-expiration").parse::<i64>().unwrap();
            let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs() as i64;
            assert!((now + 3_500..=now + 3_600).contains(&lives), "{lives}");

            let seen = owner.app(&fleet, &format!("/kv/{key}")).await.json();
            assert_eq!(
                (&seen["size"], &seen["metadata"]),
                (&json!(size), &metadata),
                "{key}"
            );
        }
    }
    let put = fleet
        .http
        .put(format!("{}/kv/app", owner.public))
        .body("abc");
    assert_eq!(reply(put).await.status, 200);
    let got = other.get(&fleet, "kv/sessions/values/app").await;
    assert_eq!(
        (&got.body[..], got.header("celld-metadata")),
        (&b"abc"[..], r#"{"by":"app"}"#)
    );
    assert_eq!(got.header("celld-expiration"), "");

    assert_eq!(
        other
            .ask(&fleet, Method::DELETE, "kv/sessions/values/app", "")
            .await
            .status,
        200
    );
    let gone = other.get(&fleet, "kv/sessions/values/app").await;
    assert_eq!(gone.refusal(), refused(404, "no_such_key"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_kv_request_has_a_code_and_writes_nothing() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let put = |path: &str, body: reqwest::Body| {
        let path = format!("kv/sessions/values/{path}");
        let request = node.request(&fleet, Method::PUT, &path).body(body);
        async { reply(request).await.refusal() }
    };
    assert_eq!(put("", "x".into()).await, refused(400, "invalid_key"));
    assert_eq!(
        put(&"k".repeat(513), "x".into()).await,
        refused(400, "invalid_key")
    );
    assert_eq!(
        put("k?expiration_ttl=59", "x".into()).await,
        refused(400, "invalid_expiration")
    );
    assert_eq!(
        put("k?expiration=5", "x".into()).await,
        refused(400, "invalid_expiration")
    );
    assert_eq!(
        put("k?expiration=soon", "x".into()).await,
        refused(400, "invalid_number")
    );
    let large = bytes((25 << 20) + 1);
    assert_eq!(
        put("k", large.clone().into()).await,
        refused(413, "value_too_large")
    );
    assert_eq!(
        put("k", streamed(large)).await,
        refused(413, "value_too_large")
    );
    for (metadata, status, code) in [
        ("{", 400, "invalid_metadata"),
        (
            &format!("\"{}\"", "x".repeat(1_023)),
            413,
            "metadata_too_large",
        ),
    ] {
        let request = node.request(&fleet, Method::PUT, "kv/sessions/values/k");
        let answer = reply(request.header("celld-metadata", metadata).body("x")).await;
        assert_eq!(answer.refusal(), refused(status, code));
    }
    let page = node.get(&fleet, "kv/sessions/keys").await.json();
    assert_eq!(
        page,
        json!({"keys": [], "list_complete": true, "cursor": null})
    );
    // What one reads can be written back, and is the same then.
    let metadata = r#"{"z":12345678901234567890123,"a":"\u044f"}"#;
    for _ in 0..2 {
        let request = node.request(&fleet, Method::PUT, "kv/sessions/values/m");
        let put = reply(request.header("celld-metadata", metadata).body("x")).await;
        assert_eq!(put.status, 200);
        let got = node.get(&fleet, "kv/sessions/values/m").await;
        assert_eq!(got.header("celld-metadata"), metadata);
        let page = node.get(&fleet, "kv/sessions/keys").await.body;
        let page = String::from_utf8(page).unwrap();
        assert!(
            page.contains(r#""metadata":{"z":12345678901234567890123,"a":"я"}"#),
            "{page}"
        );
    }
    let cursor = node.get(&fleet, "kv/sessions/keys?cursor=xyz").await;
    assert_eq!(cursor.refusal(), refused(400, "invalid_cursor"));
}

/// A message can have 128 KB, and a hundred of them would be 13 MB in one answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_with_large_messages_ends_early() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let text = "x".repeat(128_000);
    let two = json!([{"body": text, "contentType": "text"}, {"body": text, "contentType": "text"}]);
    for _ in 0..10 {
        let sent = node
            .post(&fleet, "queue/jobs/send", json!({"messages": two}))
            .await;
        assert_eq!(sent.status, 200);
    }
    let count = |reply: Reply| reply.json()["messages"].as_array().unwrap().len();
    assert_eq!(
        count(node.get(&fleet, "queue/jobs/peek?limit=100").await),
        9
    );
    let mut pulled = Vec::new();
    for _ in 0..4 {
        let pull = node
            .post(&fleet, "queue/jobs/pull", json!({"batchSize": 100}))
            .await;
        pulled.push(count(pull));
    }
    assert_eq!(pulled, [9, 9, 2, 0]);
}

/// Ten thousand keys through a node that has little memory for such requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_file_of_ten_thousand_keys_goes_in_and_out_again() {
    let fleet = Fleet::deployed().await;
    let node = fleet
        .node_with("node", &[("CELLD_DATA_SERVICES_MEMORY_MB", "8")])
        .await;
    let filler = "ж".repeat(480);
    let entries: Vec<_> = (0..10_000)
        .map(|n| json!({"key": format!("k{n:05}"), "value": format!("v{n}"), "metadata": {"m": filler}}))
        .collect();
    // The file as it is, and the same again: the second one harms nothing.
    for _ in 0..2 {
        let file = serde_json::to_vec_pretty(&entries).unwrap();
        let put = node
            .ask(&fleet, Method::POST, "kv/sessions/put", streamed(file))
            .await;
        assert_eq!((put.status, put.json()), (200, json!({"written": 10_000})));
    }
    let (mut keys, mut cursor) = (Vec::new(), String::new());
    loop {
        let page = node
            .get(
                &fleet,
                &format!("kv/sessions/keys?prefix=k0&cursor={cursor}"),
            )
            .await
            .json();
        let found = page["keys"].as_array().unwrap();
        assert!(found
            .iter()
            .all(|key| key["metadata"]["m"] == filler.as_str()));
        keys.extend(
            found
                .iter()
                .map(|key| key["name"].as_str().unwrap().to_owned()),
        );
        match page["cursor"].as_str() {
            Some(next) => cursor = next.to_owned(),
            None => break,
        }
        assert_eq!(page["list_complete"], false);
    }
    assert_eq!(keys.len(), 10_000);
    assert!(keys.is_sorted());

    let asked = json!(["k00007", "none", "k09999"]);
    let lines = node.post(&fleet, "kv/sessions/get", asked).await;
    let lines = String::from_utf8(lines.body).unwrap();
    let lines: Vec<Value> = lines
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        lines[0],
        json!({"key": "k00007", "value": base64(b"v7"), "metadata": {"m": filler}})
    );
    assert_eq!(lines[1], json!({"key": "none", "value": null}));
    assert_eq!(
        (lines.len(), &lines[2]["value"]),
        (3, &json!(base64(b"v9999")))
    );

    let deleted = node.post(&fleet, "kv/sessions/delete", json!(keys)).await;
    assert_eq!(deleted.json(), json!({"deleted": 10_000}));
    let info = node.get(&fleet, "kv/sessions").await.json();
    assert_eq!(info, json!({"keys": 0, "bytes": 0, "stored": 0}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_write_says_how_far_it_came() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let put = |body: String| {
        let request = node
            .request(&fleet, Method::POST, "kv/sessions/put")
            .body(body);
        reply(request)
    };
    let entry = |n: usize| json!({"key": format!("k{n}"), "value": "v"}).to_string();
    // Lines work as well as a list, and an entry can be large.
    let large = json!({"key": "large", "value": base64(&bytes(25 << 20)), "base64": true});
    let lines = put(format!("{}\n{large}\n{}\n", entry(0), entry(1))).await;
    assert_eq!((lines.status, lines.json()), (200, json!({"written": 3})));
    let got = node.get(&fleet, "kv/sessions/values/large").await;
    assert!(got.body == bytes(25 << 20));

    let wrong = put(format!("[{},{{\"key\":\"x\"}}]", entry(2))).await;
    assert_eq!(wrong.refusal(), refused(400, "invalid_entry"));
    assert_eq!(wrong.json()["written"], 0);
    let cut = put(format!("[{}", entry(3))).await;
    assert_eq!(cut.refusal(), refused(400, "invalid_json"));

    // The first thousand is written when the entry after it turns out to be wrong.
    let mut entries: Vec<_> = (0..1_001).map(entry).collect();
    entries.push(json!({"key": "", "value": ""}).to_string());
    let half = put(format!("[{}]", entries.join(","))).await;
    assert_eq!(
        half.refusal(),
        (400, "invalid_key".into(), "unknown".into())
    );
    assert_eq!(half.json()["written"], 1_000);

    let many: Vec<_> = (0..10_001).map(entry).collect();
    let many = put(format!("[{}]", many.join(","))).await;
    assert_eq!(
        (many.status, &many.json()["code"]),
        (413, &json!("too_many_keys"))
    );
}

/// A stop does not cut a bulk write that has begun, and takes no new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_write_and_the_stop_of_its_node() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("node").await;
    let list: Vec<_> = (0..10_000)
        .map(|n| json!({"key": format!("k{n}"), "value": "v"}).to_string())
        .collect();
    let (send, receive) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(1);
    let body = reqwest::Body::wrap_stream(tokio_stream::wrappers::ReceiverStream::new(receive));
    let request = node
        .request(&fleet, Method::POST, "kv/sessions/put")
        .body(body);
    let answer = tokio::spawn(async move {
        let reply = request.send().await.ok()?;
        let status = reply.status().as_u16();
        Some((status, reply.json::<Value>().await.ok()?))
    });
    for (at, part) in list.chunks(1_000).enumerate() {
        let part = part.join("\n") + "\n";
        if send.send(Ok(part)).await.is_err() {
            break;
        }
        if at == 3 {
            let pid = node.process.id().unwrap().to_string();
            let stop = Command::new("kill").args(["-TERM", &pid]).status().await;
            assert!(stop.unwrap().success());
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    drop(send);
    let answer = answer.await.unwrap();
    // Without an answer nothing is known, which is the same as `unknown`.
    if let Some((status, body)) = answer {
        match status {
            200 => assert_eq!(body, json!({"written": 10_000})),
            _ => assert_ne!(body["state"], "failed", "{body}"),
        }
    }
    let ended = tokio::time::timeout(Duration::from_secs(60), node.process.wait()).await;
    ended.expect("the node stops").unwrap();

    let node = fleet.node("next").await;
    let again = node
        .ask(
            &fleet,
            Method::POST,
            "kv/sessions/put",
            format!("[{}]", list.join(",")),
        )
        .await;
    assert_eq!(again.json(), json!({"written": 10_000}));
    let info = node.get(&fleet, "kv/sessions").await.json();
    assert_eq!(
        (&info["keys"], &info["bytes"]),
        (&json!(10_000), &json!(10_000))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thousand_reads_of_one_key_are_quick() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let path = "kv/sessions/values/k";
    assert_eq!(
        node.ask(&fleet, Method::PUT, path, "value").await.status,
        200
    );
    let mut times = Vec::new();
    for _ in 0..1_000 {
        let begun = Instant::now();
        assert_eq!(node.get(&fleet, path).await.body, b"value");
        times.push(begun.elapsed());
    }
    times.sort();
    assert!(times[500] < Duration::from_millis(20), "{:?}", times[500]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_without_a_consumer_is_worked_off_from_outside() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    assert_eq!(node.app(&fleet, "/send").await.status, 200);
    let sent = node
        .post(
            &fleet,
            "queue/jobs/send",
            json!({"messages": [
                {"body": "text", "contentType": "text"},
                {"body": "AP8=", "contentType": "bytes"},
                {"body": 1, "delaySeconds": 3_600},
            ]}),
        )
        .await;
    assert_eq!((sent.status, &sent.json()["sent"]), (200, &json!(3)));
    let info = node.get(&fleet, "queue/jobs").await.json();
    assert_eq!(
        (&info["backlogCount"], &info["paused"]),
        (&json!(4), &json!(false))
    );
    let peek = node.get(&fleet, "queue/jobs/peek?limit=1").await.json();
    assert_eq!(peek["messages"].as_array().unwrap().len(), 1);

    let pull = |ask: Value| {
        let request = node
            .request(&fleet, Method::POST, "queue/jobs/pull")
            .body(ask.to_string());
        async {
            reply(request).await.json()["messages"]
                .as_array()
                .unwrap()
                .clone()
        }
    };
    assert_eq!(
        node.post(&fleet, "queue/jobs/pause", json!(null))
            .await
            .json()["paused"],
        true
    );
    assert!(pull(json!({})).await.is_empty());
    assert_eq!(
        node.post(&fleet, "queue/jobs/resume", json!(null))
            .await
            .json()["paused"],
        false
    );

    let first = pull(json!({"visibilityTimeoutMs": 1_500})).await;
    let bodies: Vec<_> = first
        .iter()
        .map(|m| (m["bodyBase64"].clone(), m["contentType"].clone()))
        .collect();
    let expected = [
        (&br#"{"from":"app"}"#[..], "json"),
        (b"text", "text"),
        (&[0, 255], "bytes"),
    ];
    assert_eq!(
        bodies,
        expected.map(|(body, kind)| (json!(base64(body)), json!(kind)))
    );
    assert!(first.iter().all(|message| message["attempts"] == 1));
    // They belong to the first caller now.
    assert!(pull(json!({})).await.is_empty());

    let lease = |message: &Value| message["leaseId"].clone();
    let ack = json!({
        "acks": [lease(&first[0])],
        "retries": [{"leaseId": lease(&first[1]), "delaySeconds": 0}],
    });
    let settled = node
        .post(&fleet, "queue/jobs/ack", ack.clone())
        .await
        .json();
    assert_eq!(
        (&settled["acked"], &settled["retried"]),
        (&json!(1), &json!(1))
    );
    let again = node.post(&fleet, "queue/jobs/ack", ack).await.json();
    assert_eq!((&again["acked"], &again["retried"]), (&json!(0), &json!(0)));

    // One was given back, and the lease of the other one runs out.
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    let second = pull(json!({"batchSize": 100})).await;
    let ids = |messages: &[Value]| {
        messages
            .iter()
            .map(|m| m["id"].to_string())
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(ids(&second), ids(&first[1..]));
    assert!(
        second.iter().all(|message| message["attempts"] == 2),
        "{second:?}"
    );
    // The old lease says nothing about a message that somebody else has.
    let late = json!({"acks": [lease(&first[2])]});
    assert_eq!(
        node.post(&fleet, "queue/jobs/ack", late).await.json()["acked"],
        0
    );
    let done = json!({"acks": second.iter().map(lease).collect::<Vec<_>>()});
    assert_eq!(
        node.post(&fleet, "queue/jobs/ack", done).await.json()["acked"],
        2
    );
    let purged = node
        .post(&fleet, "queue/jobs/purge", json!(null))
        .await
        .json();
    assert_eq!(
        (&purged["deleted"], &purged["leased"]),
        (&json!(1), &json!(0))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_with_a_consumer_is_looked_at_and_moved() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    for action in ["pull", "send"] {
        let answer = node
            .post(&fleet, &format!("queue/mail/{action}"), json!({}))
            .await;
        let expected = match action {
            "pull" => refused(409, "has_consumer"),
            _ => refused(400, "invalid_batch"),
        };
        assert_eq!(answer.refusal(), expected);
    }
    // The consumer fails, so the message goes to the dead letters.
    assert_eq!(
        node.post(
            &fleet,
            "queue/mail/send",
            json!({"messages": [{"body": 1}]})
        )
        .await
        .status,
        200
    );
    let lost = async {
        while node.get(&fleet, "queue/lost").await.json()["backlogCount"] != 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let lost = tokio::time::timeout(Duration::from_secs(30), lost).await;
    lost.expect("no dead letter");
    assert_eq!(
        node.post(&fleet, "queue/mail/pause", json!(null))
            .await
            .status,
        200
    );
    let moved = node
        .post(&fleet, "queue/lost/redrive?limit=5", json!(null))
        .await
        .json();
    assert_eq!(moved["redriven"], 1);
    let info = node.get(&fleet, "queue/mail").await.json();
    assert_eq!(
        (&info["backlogCount"], &info["paused"]),
        (&json!(1), &json!(true))
    );
    let peek = node.get(&fleet, "queue/mail/peek?limit=101").await;
    assert_eq!(peek.refusal(), refused(400, "invalid_number"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_is_the_same_from_outside_and_in_the_application() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let path = "r2/files/objects/%D1%8F/a%20b";
    let put = node
        .request(&fleet, Method::PUT, path)
        .header("content-type", "text/plain")
        .header("celld-r2-options", r#"{"custom":{"Owner":"\u044f"}}"#)
        .body("hello, world");
    let put = reply(put).await;
    let record = put.json();
    assert_eq!(
        (put.status, &record["key"], &record["size"]),
        (200, &json!("я/a b"), &json!(12))
    );
    let seen = node.app(&fleet, "/r2/я/a b").await.json();
    assert_eq!(
        seen,
        json!({
            "size": 12, "text": "hello, world",
            "httpMetadata": {"contentType": "text/plain"}, "customMetadata": {"Owner": "я"},
        })
    );

    for method in [Method::GET, Method::HEAD] {
        let got = reply(node.request(&fleet, method.clone(), path)).await;
        let body: &[u8] = if method == Method::GET {
            b"hello, world"
        } else {
            b""
        };
        assert_eq!((got.status, &got.body[..]), (200, body));
        assert_eq!(
            (got.header("content-length"), got.header("content-type")),
            ("12", "text/plain")
        );
        let described: Value = serde_json::from_str(got.header("celld-r2-object")).unwrap();
        assert_eq!(
            (&described["custom"], &described["etag"]),
            (&record["custom"], &record["etag"])
        );
        assert_eq!(got.header("etag"), record["etag"].as_str().unwrap());
        assert!(httpdate::parse_http_date(got.header("last-modified")).is_ok());
    }
    let etag = record["etag"].as_str().unwrap();
    for (name, value, status, body) in [
        ("range", "bytes=7-", 206, &b"world"[..]),
        ("range", "bytes=0-4", 206, b"hello"),
        ("range", "bytes=-2", 206, b"ld"),
        ("if-match", etag, 200, b"hello, world"),
    ] {
        let got = reply(node.request(&fleet, Method::GET, path).header(name, value)).await;
        assert_eq!(
            (got.status, &got.body[..]),
            (status, body),
            "{name}: {value}"
        );
    }
    let past = reply(
        node.request(&fleet, Method::GET, path)
            .header("range", "bytes=12-"),
    )
    .await;
    assert_eq!(past.refusal(), refused(416, "invalid_range"));

    let wrong = node
        .request(&fleet, Method::PUT, path)
        .header("if-match", "\"999\"")
        .body("x");
    assert_eq!(
        reply(wrong).await.refusal(),
        refused(412, "precondition_failed")
    );
    let right = node
        .request(&fleet, Method::PUT, path)
        .header("if-match", etag)
        .body("second");
    assert_eq!(reply(right).await.status, 200);
    let fresh = node
        .request(&fleet, Method::PUT, path)
        .header("if-none-match", "*")
        .body("x");
    assert_eq!(
        reply(fresh).await.refusal(),
        refused(412, "precondition_failed")
    );
    let sum = node
        .request(&fleet, Method::PUT, path)
        .body("third")
        .header(
            "celld-r2-options",
            r#"{"verify":{"md5":"00000000000000000000000000000000"}}"#,
        );
    assert_eq!(
        reply(sum).await.refusal(),
        refused(400, "checksum_mismatch")
    );
    assert_eq!(node.get(&fleet, path).await.body, b"second");

    for key in ["a/1", "a/2", "b"] {
        let path = format!("r2/files/objects/{key}");
        assert_eq!(node.ask(&fleet, Method::PUT, &path, "x").await.status, 200);
    }
    // The order is the one of the encoded keys, as in the binding.
    let page = node
        .get(&fleet, "r2/files/objects?delimiter=/&limit=2")
        .await
        .json();
    assert_eq!(
        (&page["prefixes"], &page["truncated"]),
        (&json!(["я/", "a/"]), &json!(true)),
        "{page}"
    );
    let cursor = page["cursor"].as_str().unwrap();
    let rest = format!("r2/files/objects?delimiter=/&cursor={cursor}");
    let rest = node.get(&fleet, &rest).await.json();
    assert_eq!(
        (&rest["objects"][0]["key"], &rest["cursor"]),
        (&json!("b"), &Value::Null),
        "{rest}"
    );

    let deleted = node
        .post(&fleet, "r2/files/delete", json!(["a/1", "a/2", "none"]))
        .await;
    assert_eq!(
        (deleted.status, deleted.json()),
        (200, json!({"deleted": 3}))
    );
    assert_eq!(
        node.ask(&fleet, Method::DELETE, "r2/files/objects/b", "")
            .await
            .status,
        200
    );
    let gone = node.get(&fleet, "r2/files/objects/b").await;
    assert_eq!(gone.refusal(), refused(404, "no_such_object"));
}

/// A client that goes away in the middle leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_object_goes_through_as_a_stream() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let path = "r2/files/objects/large";
    let body = bytes(30 << 20);
    fleet.s3.take_calls();
    let put = node
        .ask(&fleet, Method::PUT, path, streamed(body.clone()))
        .await;
    assert_eq!((put.status, &put.json()["size"]), (200, &json!(30 << 20)));
    let ops = |fleet: &Fleet| {
        let calls = fleet.s3.take_calls().into_iter();
        let calls = calls.filter(|call| call.key.starts_with("r2/files/"));
        calls.map(|call| call.op).collect::<Vec<_>>()
    };
    assert_eq!(
        ops(&fleet),
        ["BEGIN", "PART", "PART", "PART", "PART", "COMPLETE"]
    );

    let got = node.get(&fleet, path).await;
    assert!(got.status == 200 && got.body == body);
    assert_eq!(ops(&fleet), ["GET"]);
    let range = node
        .request(&fleet, Method::GET, path)
        .header("range", "bytes=1000000-20000000");
    let got = reply(range).await;
    assert!(got.status == 206 && got.body == body[1_000_000..=20_000_000]);
    assert_eq!(
        got.header("content-range"),
        format!("bytes 1000000-20000000/{}", 30 << 20)
    );
    assert_eq!(ops(&fleet), ["GET"]);

    // A client that goes on with its download gets the rest of the same object only.
    let etag = put.json()["etag"].as_str().unwrap().to_owned();
    let go_on = |etag: &str| {
        let request = node.request(&fleet, Method::GET, path);
        reply(
            request
                .header("range", "bytes=31000000-")
                .header("if-range", etag),
        )
    };
    let rest = go_on(&etag).await;
    assert!(rest.status == 206 && rest.body == body[31_000_000..]);
    for other in [
        "\"999\"",
        &format!("W/{etag}"),
        "Thu, 01 Jan 1970 00:00:02 GMT",
    ] {
        let whole = go_on(other).await;
        assert!(whole.status == 200 && whole.body == body, "{other}");
    }
    ops(&fleet);

    // A client that takes the beginning only.
    let mut early = node
        .request(&fleet, Method::GET, path)
        .send()
        .await
        .unwrap();
    early.chunk().await.unwrap().unwrap();
    drop(early);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(ops(&fleet), ["GET"]);

    let too_late = node
        .request(&fleet, Method::PUT, path)
        .header("if-match", "\"1\"")
        .body(body.clone());
    assert_eq!(
        reply(too_late).await.refusal(),
        refused(400, "condition_not_possible")
    );

    // The same when the node learns the size only from the body.
    let unknown = node
        .request(&fleet, Method::PUT, path)
        .header("if-match", "\"1\"")
        .body(streamed(body));
    assert_eq!(
        reply(unknown).await.refusal(),
        refused(400, "condition_not_possible")
    );
    assert_eq!(fleet.s3.open_uploads(), 0);

    // A client that breaks off in the middle of its body.
    let (send, receive) = tokio::sync::mpsc::channel(1);
    let broken = reqwest::Body::wrap_stream(tokio_stream::wrappers::ReceiverStream::new(receive));
    let request = node
        .request(&fleet, Method::PUT, "r2/files/objects/broken")
        .body(broken);
    let request = tokio::spawn(request.send());
    send.send(Ok(bytes(20 << 20))).await.unwrap();
    while fleet.s3.open_uploads() == 0 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    send.send(Err(std::io::Error::other("gone"))).await.unwrap();
    assert!(request.await.unwrap().is_err());
    let removed = async {
        while fleet.s3.open_uploads() > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let removed = tokio::time::timeout(Duration::from_secs(20), removed).await;
    removed.expect("the parts stay");
    assert_eq!(
        node.get(&fleet, "r2/files/objects/broken").await.status,
        404
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_in_parts_goes_over_two_nodes() {
    let fleet = Fleet::deployed().await;
    let few = [
        ("CELLD_DATA_SERVICES_MEMORY_MB", "8"),
        ("CELLD_DATA_SERVICES_WAIT_MS", "1000"),
    ];
    let (one, two) = tokio::join!(fleet.node_with("one", &few), fleet.node("two"));
    let path = "r2/files/uploads/parts";
    let begun = one
        .request(&fleet, Method::POST, path)
        .header("celld-r2-options", r#"{"custom":{"a":"b"}}"#);
    let begun = reply(begun).await.json();
    let id = begun["uploadId"].as_str().unwrap();
    let body = bytes(11 << 20);
    let mut parts = Vec::new();
    for (node, number, part) in [(&two, 2, &body[6 << 20..]), (&one, 1, &body[..6 << 20])] {
        let path = format!("{path}?upload_id={id}&part={number}");
        let sent = node.ask(&fleet, Method::PUT, &path, part.to_vec()).await;
        assert_eq!(
            (sent.status, &sent.json()["partNumber"]),
            (200, &json!(number))
        );
        parts.push(sent.json());
    }
    let large = one
        .ask(
            &fleet,
            Method::PUT,
            &format!("{path}?upload_id={id}&part=3"),
            bytes(9 << 20),
        )
        .await;
    assert_eq!(large.refusal(), refused(413, "part_too_large"));
    let unknown = format!("{path}?upload_id={id}x&part=3");
    let unknown = one.ask(&fleet, Method::PUT, &unknown, "x").await;
    assert_eq!(unknown.refusal(), refused(404, "no_such_upload"));
    let gap = two
        .post(&fleet, &format!("{path}?upload_id={id}"), json!([parts[0]]))
        .await;
    assert_eq!(gap.refusal(), refused(400, "invalid_parts"));

    // The second time the upload is gone, and the object says that it is the one of it.
    for node in [&two, &one] {
        let done = node
            .post(&fleet, &format!("{path}?upload_id={id}"), json!(parts))
            .await;
        let record = done.json();
        assert_eq!(
            (done.status, &record["size"]),
            (200, &json!(11 << 20)),
            "{record}"
        );
        assert_eq!(record["custom"], json!({"a": "b"}));
    }
    assert!(one.get(&fleet, "r2/files/objects/parts").await.body == body);

    let begun = one.post(&fleet, path, json!(null)).await.json();
    let path = format!("{path}?upload_id={}", begun["uploadId"].as_str().unwrap());
    for _ in 0..2 {
        assert_eq!(two.ask(&fleet, Method::DELETE, &path, "").await.status, 200);
    }
    assert_eq!(fleet.s3.open_uploads(), 0);

    let promised = [
        ("if-match", "\"1\""),
        ("celld-r2-options", r#"{"verify":{"md5":"0"}}"#),
    ];
    for (name, value) in promised {
        let begun = one
            .request(&fleet, Method::POST, "r2/files/uploads/no")
            .header(name, value);
        let expected = refused(400, "condition_not_possible");
        assert_eq!(reply(begun).await.refusal(), expected, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_body_waits_for_room_and_one_that_hangs_gives_it_back() {
    let fleet = Fleet::deployed().await;
    let few = [
        ("CELLD_DATA_SERVICES_MEMORY_MB", "8"),
        ("CELLD_DATA_SERVICES_WAIT_MS", "1000"),
    ];
    let node = fleet.node_with("node", &few).await;
    // The length is not known, so it takes the whole room. It never pauses for long.
    let (send, receive) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(1);
    let slow = reqwest::Body::wrap_stream(tokio_stream::wrappers::ReceiverStream::new(receive));
    let path = "kv/sessions/values/slow";
    let slow = node.request(&fleet, Method::PUT, path).body(slow).send();
    let slow = tokio::spawn(slow);
    let drip = {
        let send = send.clone();
        tokio::spawn(async move {
            while send.send(Ok(vec![1])).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let put = || node.ask(&fleet, Method::PUT, "r2/files/objects/a", bytes(2 << 20));
    assert_eq!(put().await.refusal(), refused(503, "busy"));
    // A small request needs no room.
    let small = node
        .ask(&fleet, Method::PUT, "r2/files/objects/b", "x")
        .await;
    assert_eq!(small.status, 200);

    // Now it hangs, and the next one gets its room.
    drip.abort();
    let hung = slow.await.unwrap().unwrap();
    assert_eq!(hung.status(), 408);
    assert_eq!(hung.json::<Value>().await.unwrap()["code"], "body_stalled");
    drop(send);
    assert_eq!(put().await.status, 200);
}
