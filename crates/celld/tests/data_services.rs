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
    if (url.pathname === "/do") {
      const { on, op, key, value, options } = await request.json();
      const store = on === "kv" ? env.KV : env.FILES;
      if (op === "put") {
        try {
          await store.put(key, value, options);
        } catch (error) {
          return Response.json({ error: error.message });
        }
      }
      if (op === "delete") await store.delete(key);
      if (op === "head") return Response.json((await store.head(key)).customMetadata);
      if (op === "get") {
        const found = await store.get(key);
        return Response.json(on === "kv" || found === null ? found : await found.text());
      }
      if (op === "list") {
        const page = await store.list(options);
        return Response.json({
          keys: (page.keys ?? page.objects).map((entry) => entry.name ?? entry.key),
          cursor: page.cursor ?? null,
        });
      }
    }
    if (url.pathname === "/send") await env.JOBS.send({ from: "app" });
    return new Response("ok");
  },
  async scheduled(event, env) {
    await env.KV.put("cron", String(event.scheduledTime));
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
        std::fs::write(fleet.root.path().join("token"), "secret").unwrap();
        fleet.deploy(WORKER).await;
        fleet
    }

    async fn deploy(&self, worker: &str) {
        std::fs::write(self.root.path().join("index.js"), worker).unwrap();
        let deployed = self.command("cli", &["deploy", "."]).output().await;
        let deployed = deployed.unwrap();
        let stderr = String::from_utf8_lossy(&deployed.stderr);
        assert!(deployed.status.success(), "{stderr}");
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

    async fn backlog(&self, fleet: &Fleet, queue: &str) -> u64 {
        let metrics = self.get(fleet, &format!("queue/{queue}/metrics")).await;
        metrics.json()["backlog_count"].as_u64().unwrap()
    }

    async fn pause(&self, fleet: &Fleet, queue: &str, paused: bool) -> Value {
        let change = json!({"settings": {"delivery_paused": paused}}).to_string();
        let path = format!("queue/{queue}");
        self.ask(fleet, Method::PATCH, &path, change).await.json()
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

/// The answer to a list of keys that are all done.
fn done(count: usize) -> Value {
    json!({"successful_key_count": count, "unsuccessful_keys": []})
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
            assert_eq!((put.status, put.json()), (200, json!({})), "{key}");

            let got = node.get(&fleet, &path).await;
            assert_eq!(got.status, 200, "{key}");
            assert!(got.body == value, "{key}: {} bytes", got.body.len());
            let metadata = json!({"z": "я", "a": 1.5});
            assert_eq!(
                serde_json::from_str::<Value>(got.header("celld-metadata")).unwrap(),
                metadata
            );
            let alone = node
                .get(&fleet, &path.replacen("values", "metadata", 1))
                .await;
            assert_eq!(alone.json(), metadata);
            let lives = got.header("expiration").parse::<i64>().unwrap();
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
    assert_eq!(got.header("expiration"), "");
    // A key that only begins like another one has nothing.
    for (key, expected) in [("app", 200), ("ap", 404), ("none", 404)] {
        let path = format!("kv/sessions/metadata/{key}");
        assert_eq!(other.get(&fleet, &path).await.status, expected, "{key}");
    }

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
    let form = node.request(&fleet, Method::PUT, "kv/sessions/values/k");
    let form = form.header("content-type", "multipart/form-data; boundary=x");
    let form = reply(form.body("--x--")).await;
    assert_eq!(form.refusal(), refused(415, "form_not_supported"));
    let page = node.get(&fleet, "kv/sessions/keys").await.json();
    assert_eq!(page, json!({"keys": [], "list_complete": true}));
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
    let two =
        json!([{"body": text, "content_type": "text"}, {"body": text, "content_type": "text"}]);
    for _ in 0..10 {
        let sent = node
            .post(
                &fleet,
                "queue/jobs/messages/batch",
                json!({"messages": two}),
            )
            .await;
        assert_eq!(sent.status, 200);
    }
    let count = |reply: Reply| reply.json()["messages"].as_array().unwrap().len();
    assert_eq!(
        count(
            node.post(
                &fleet,
                "queue/jobs/messages/peek",
                json!({"batch_size": 100})
            )
            .await
        ),
        9
    );
    let mut pulled = Vec::new();
    for _ in 0..4 {
        let pull = node
            .post(
                &fleet,
                "queue/jobs/messages/pull",
                json!({"batch_size": 100}),
            )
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
            .ask(&fleet, Method::PUT, "kv/sessions/bulk", streamed(file))
            .await;
        assert_eq!((put.status, put.json()), (200, done(10_000)));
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

    let get = |mut ask: Value| {
        ask["keys"] = json!(["k00007", "none", "k09999", "none"]);
        let node = &node;
        let fleet = &fleet;
        async move { node.post(fleet, "kv/sessions/bulk/get", ask).await.json() }
    };
    let values = json!({"values": {"k00007": "v7", "none": null, "k09999": "v9999"}});
    assert_eq!(get(json!({})).await, values);
    let values = get(json!({"type": "base64", "withMetadata": true})).await;
    let entry = |value: &[u8]| json!({"value": base64(value), "metadata": {"m": filler}});
    let expected = json!({"k00007": entry(b"v7"), "none": null, "k09999": entry(b"v9999")});
    assert_eq!(values["values"], expected);

    let deleted = node
        .post(&fleet, "kv/sessions/bulk/delete", json!(keys))
        .await;
    assert_eq!(deleted.json(), done(10_000));
    let info = node.get(&fleet, "kv/sessions").await.json();
    assert_eq!(info, json!({"keys": 0, "bytes": 0, "stored": 0}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_write_says_how_far_it_came() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let put = |body: String| {
        let request = node
            .request(&fleet, Method::PUT, "kv/sessions/bulk")
            .body(body);
        reply(request)
    };
    let entry = |n: usize| json!({"key": format!("k{n}"), "value": "v"}).to_string();
    // Lines work as well as a list, and an entry can be large.
    let large = json!({"key": "large", "value": base64(&bytes(25 << 20)), "base64": true});
    let lines = put(format!("{}\n{large}\n{}\n", entry(0), entry(1))).await;
    assert_eq!((lines.status, lines.json()), (200, done(3)));
    let got = node.get(&fleet, "kv/sessions/values/large").await;
    assert!(got.body == bytes(25 << 20));
    let ask = json!({"keys": ["k0", "large", "k1"], "type": "base64"});
    let got = node.post(&fleet, "kv/sessions/bulk/get", ask).await.json();
    assert!(got["values"]["large"] == large["value"] && got["values"]["k1"] == base64(b"v"));

    let wrong = put(format!("[{},{{\"key\":\"x\"}}]", entry(2))).await;
    assert_eq!(wrong.refusal(), refused(400, "invalid_entry"));
    assert_eq!(wrong.json()["successful_key_count"], 0);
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
    assert_eq!(half.json()["successful_key_count"], 1_000);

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
        .request(&fleet, Method::PUT, "kv/sessions/bulk")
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
            200 => assert_eq!(body, done(10_000)),
            _ => assert_ne!(body["state"], "failed", "{body}"),
        }
    }
    let ended = tokio::time::timeout(Duration::from_secs(60), node.process.wait()).await;
    ended.expect("the node stops").unwrap();

    let node = fleet.node("next").await;
    let again = node
        .ask(
            &fleet,
            Method::PUT,
            "kv/sessions/bulk",
            format!("[{}]", list.join(",")),
        )
        .await;
    assert_eq!(again.json(), done(10_000));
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
            "queue/jobs/messages/batch",
            json!({"messages": [
                {"body": "text", "content_type": "text"},
                {"body": "AP8=", "content_type": "bytes"},
                {"body": 1, "delay_seconds": 3_600},
            ]}),
        )
        .await;
    let sent = sent.json()["metadata"]["metrics"].clone();
    assert_eq!(sent["backlog_count"], 4, "{sent}");
    assert_eq!(node.backlog(&fleet, "jobs").await, 4);
    let info = node.get(&fleet, "queue/jobs").await.json();
    let queue =
        |paused: bool| json!({"queue_name": "jobs", "settings": {"delivery_paused": paused}});
    assert_eq!(info, queue(false));
    let peek = node
        .post(&fleet, "queue/jobs/messages/peek", json!({"batch_size": 1}))
        .await
        .json();
    assert_eq!(peek["messages"].as_array().unwrap().len(), 1);

    let pull = |ask: Value| {
        let request = node
            .request(&fleet, Method::POST, "queue/jobs/messages/pull")
            .body(ask.to_string());
        async {
            reply(request).await.json()["messages"]
                .as_array()
                .unwrap()
                .clone()
        }
    };
    assert_eq!(node.pause(&fleet, "jobs", true).await, queue(true));
    assert!(pull(json!({})).await.is_empty());
    assert_eq!(node.pause(&fleet, "jobs", false).await, queue(false));

    let first = pull(json!({"visibility_timeout_ms": 1_500})).await;
    let bodies: Vec<_> = first
        .iter()
        .map(|m| (m["body"].clone(), m["metadata"]["CF-Content-Type"].clone()))
        .collect();
    let expected = [
        (base64(br#"{"from":"app"}"#), "json"),
        ("text".to_owned(), "text"),
        (base64(&[0, 255]), "bytes"),
    ];
    assert_eq!(
        bodies,
        expected.map(|(body, kind)| (json!(body), json!(kind)))
    );
    assert!(first.iter().all(|message| message["attempts"] == 1));
    // They belong to the first caller now.
    assert!(pull(json!({})).await.is_empty());

    let lease = |message: &Value| message["lease_id"].clone();
    let ack = json!({
        "acks": [{"lease_id": lease(&first[0])}],
        "retries": [{"lease_id": lease(&first[1]), "delay_seconds": 0}],
    });
    let settled = node
        .post(&fleet, "queue/jobs/messages/ack", ack.clone())
        .await
        .json();
    assert_eq!(
        settled,
        json!({"ackCount": 1, "retryCount": 1, "warnings": {}})
    );
    let again = node
        .post(&fleet, "queue/jobs/messages/ack", ack)
        .await
        .json();
    assert_eq!(
        (&again["ackCount"], &again["retryCount"]),
        (&json!(0), &json!(0))
    );
    let warnings = again["warnings"].as_object().unwrap();
    assert!(first[..2]
        .iter()
        .all(|m| warnings.contains_key(m["lease_id"].as_str().unwrap())));

    // One was given back, and the lease of the other one runs out.
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    let second = pull(json!({"batch_size": 100})).await;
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
    let late = json!({"acks": [{"lease_id": lease(&first[2])}]});
    assert_eq!(
        node.post(&fleet, "queue/jobs/messages/ack", late)
            .await
            .json()["ackCount"],
        0
    );
    let done =
        json!({"acks": second.iter().map(|m| json!({"lease_id": lease(m)})).collect::<Vec<_>>()});
    assert_eq!(
        node.post(&fleet, "queue/jobs/messages/ack", done)
            .await
            .json()["ackCount"],
        2
    );
    let purged = node
        .post(
            &fleet,
            "queue/jobs/purge",
            json!({"delete_messages_permanently": true}),
        )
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
    for action in ["pull", "batch"] {
        let answer = node
            .post(&fleet, &format!("queue/mail/messages/{action}"), json!({}))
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
            "queue/mail/messages/batch",
            json!({"messages": [{"body": 1}]})
        )
        .await
        .status,
        200
    );
    let lost = async {
        while node.backlog(&fleet, "lost").await != 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let lost = tokio::time::timeout(Duration::from_secs(30), lost).await;
    lost.expect("no dead letter");
    node.pause(&fleet, "mail", true).await;
    let moved = node
        .post(&fleet, "queue/lost/redrive?limit=5", json!(null))
        .await
        .json();
    assert_eq!(moved["redriven"], 1);
    assert_eq!(node.backlog(&fleet, "mail").await, 1);
    let info = node.get(&fleet, "queue/mail").await.json();
    assert_eq!(info["settings"]["delivery_paused"], true);
    let peek = json!({"batch_size": 101});
    let peek = node.post(&fleet, "queue/mail/messages/peek", peek).await;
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
        .header(
            "celld-r2-options",
            r#"{"custom_metadata":{"Owner":"\u044f"}}"#,
        )
        .body("hello, world");
    let put = reply(put).await;
    let record = put.json();
    assert_eq!(
        (put.status, &record["key"], &record["size"]),
        (200, &json!("я/a b"), &json!(12))
    );
    // In a header the etag has quotes, and in the record it has none.
    let etag = &format!("\"{}\"", record["etag"].as_str().unwrap());
    let date = chrono::DateTime::parse_from_rfc3339(record["uploaded"].as_str().unwrap());
    assert!(date.is_ok() && record["uploaded"] == record["last_modified"]);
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
            (&described["custom_metadata"], &described["etag"]),
            (&record["custom_metadata"], &record["etag"])
        );
        assert_eq!(got.header("etag"), etag);
        assert!(httpdate::parse_http_date(got.header("last-modified")).is_ok());
    }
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
            r#"{"checksums":{"md5":"00000000000000000000000000000000"}}"#,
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
        .get(&fleet, "r2/files/objects?delimiter=/&per_page=2")
        .await
        .json();
    assert_eq!(
        (&page["delimited"], &page["is_truncated"]),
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
    let etag = format!("\"{}\"", put.json()["etag"].as_str().unwrap());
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
        .header("celld-r2-options", r#"{"custom_metadata":{"a":"b"}}"#);
    let begun = reply(begun).await.json();
    let id = begun["uploadId"].as_str().unwrap();
    let body = bytes(11 << 20);
    let mut parts = Vec::new();
    for (node, number, part) in [(&two, 2, &body[6 << 20..]), (&one, 1, &body[..6 << 20])] {
        let path = format!("{path}?uploadId={id}&partNumber={number}");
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
            &format!("{path}?uploadId={id}&partNumber=3"),
            bytes(9 << 20),
        )
        .await;
    assert_eq!(large.refusal(), refused(413, "part_too_large"));
    let unknown = format!("{path}?uploadId={id}x&partNumber=3");
    let unknown = one.ask(&fleet, Method::PUT, &unknown, "x").await;
    assert_eq!(unknown.refusal(), refused(404, "no_such_upload"));
    let gap = two
        .post(&fleet, &format!("{path}?uploadId={id}"), json!([parts[0]]))
        .await;
    assert_eq!(gap.refusal(), refused(400, "invalid_parts"));

    // The second time the upload is gone, and the object says that it is the one of it.
    for node in [&two, &one] {
        let done = node
            .post(&fleet, &format!("{path}?uploadId={id}"), json!(parts))
            .await;
        let record = done.json();
        assert_eq!(
            (done.status, &record["size"]),
            (200, &json!(11 << 20)),
            "{record}"
        );
        assert_eq!(record["custom_metadata"], json!({"a": "b"}));
    }
    assert!(one.get(&fleet, "r2/files/objects/parts").await.body == body);

    let begun = one.post(&fleet, path, json!(null)).await.json();
    let path = format!("{path}?uploadId={}", begun["uploadId"].as_str().unwrap());
    for _ in 0..2 {
        assert_eq!(two.ask(&fleet, Method::DELETE, &path, "").await.status, 200);
    }
    assert_eq!(fleet.s3.open_uploads(), 0);

    let promised = [
        ("if-match", "\"1\""),
        ("celld-r2-options", r#"{"checksums":{"md5":"0"}}"#),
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

/// Names that a path, a header, XML, or the store treats as something else.
const NAMES: [&str; 22] = [
    "plain/a b.txt",
    "отчёт.txt",
    "папка/ключ пробел.txt",
    "100%.txt",
    "a%20b",
    "a~b",
    "a%7Eb",
    "a#b",
    "a?b",
    "a[1]",
    "a+b&c=<d>\"e'",
    "a&amp;b",
    "a//b",
    "/top",
    "x/",
    "-k",
    "back\\slash",
    "dots/.../.x",
    "dots/../up",
    "./here",
    "dots/.",
    "日本/🙂",
];

fn encoded(text: &str) -> String {
    let all = percent_encoding::NON_ALPHANUMERIC;
    percent_encoding::utf8_percent_encode(text, all).to_string()
}

/// The application and the requests from outside, to one of the two stores.
struct Ways<'a> {
    fleet: &'a Fleet,
    node: &'a Node,
    /// `kv` or `r2`.
    on: &'static str,
}

impl Ways<'_> {
    async fn app(&self, mut ask: Value) -> Value {
        ask["on"] = self.on.into();
        let url = format!("{}/do", self.node.public);
        let request = self.fleet.http.post(url).body(ask.to_string());
        let reply = reply(request).await;
        assert_eq!(reply.status, 200, "{ask}");
        match ask["op"].as_str() {
            Some("put" | "delete") if reply.body == b"ok" => Value::Null,
            _ => reply.json(),
        }
    }

    fn path(&self, key: &str) -> String {
        let key = encoded(key);
        match self.on {
            "kv" => format!("kv/sessions/values/{key}"),
            _ => format!("r2/files/objects/{key}"),
        }
    }

    async fn put(&self, outside: bool, key: &str, value: &str) {
        if !outside {
            let put = json!({"op": "put", "key": key, "value": value});
            assert_eq!(self.app(put).await, Value::Null, "{key}");
            return;
        }
        let path = self.path(key);
        let put = self
            .node
            .ask(self.fleet, Method::PUT, &path, value.to_owned());
        assert_eq!(put.await.status, 200, "{key}");
    }

    async fn get(&self, outside: bool, key: &str) -> Option<String> {
        if !outside {
            let value = self.app(json!({"op": "get", "key": key})).await;
            return value.as_str().map(str::to_owned);
        }
        let got = self.node.get(self.fleet, &self.path(key)).await;
        match got.status {
            200 => Some(String::from_utf8(got.body).unwrap()),
            status => {
                assert_eq!(status, 404, "{key}");
                None
            }
        }
    }

    async fn delete(&self, outside: bool, key: &str) {
        if !outside {
            self.app(json!({"op": "delete", "key": key})).await;
            return;
        }
        let path = self.path(key);
        let gone = self.node.ask(self.fleet, Method::DELETE, &path, "").await;
        assert_eq!(gone.status, 200, "{key}");
    }

    /// Every name of the list, sorted, with so many to a page. One that comes twice is
    /// there twice.
    async fn list(&self, outside: bool, prefix: &str, limit: usize) -> Vec<String> {
        let (mut names, mut cursor) = (Vec::new(), None::<String>);
        for _ in 0..60 {
            let page = if outside {
                let path = match self.on {
                    "kv" => "kv/sessions/keys",
                    _ => "r2/files/objects",
                };
                let next = encoded(cursor.as_deref().unwrap_or_default());
                let size = if self.on == "kv" { "limit" } else { "per_page" };
                let path = format!(
                    "{path}?{size}={limit}&prefix={}&cursor={next}",
                    encoded(prefix)
                );
                let page = self.node.get(self.fleet, &path).await.json();
                let (found, name) = match self.on {
                    "kv" => (&page["keys"], "name"),
                    _ => (&page["objects"], "key"),
                };
                let found = found.as_array().unwrap_or_else(|| panic!("{path}: {page}"));
                let keys = found.iter().map(|entry| entry[name].clone());
                json!({"keys": keys.collect::<Vec<_>>(), "cursor": page["cursor"]})
            } else {
                let options = json!({"prefix": prefix, "limit": limit, "cursor": cursor});
                self.app(json!({"op": "list", "options": options})).await
            };
            let found = page["keys"].as_array().unwrap().iter();
            names.extend(found.map(|name| name.as_str().unwrap().to_owned()));
            cursor = page["cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                names.sort();
                return names;
            }
        }
        panic!("the pages of {prefix:?} do not end: {names:?}");
    }
}

/// What one way writes under any name, the other one reads, lists and deletes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_name_is_the_same_from_outside_and_in_the_application() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let longest = |on: &str| "я".repeat(if on == "kv" { 256 } else { 512 });
    for on in ["kv", "r2"] {
        let ways = Ways {
            fleet: &fleet,
            node: &node,
            on,
        };
        let longest = longest(on);
        let gone_of = |count: usize| match on {
            "kv" => done(count),
            _ => json!({"deleted": count}),
        };
        // The object store of the test keeps names in memory, so a long one fits there.
        let names = NAMES.into_iter().chain([longest.as_str()]);
        let mut names: Vec<&str> = names.collect();
        names.sort_unstable();
        for writer in [false, true] {
            for name in &names {
                ways.put(writer, name, &format!("{writer} {name}")).await;
            }
            for reader in [false, true] {
                for name in &names {
                    let expected = Some(format!("{writer} {name}"));
                    assert_eq!(ways.get(reader, name).await, expected, "{on} {name:?}");
                }
                assert_eq!(ways.list(reader, "", 2).await, names, "{on} {reader}");
                for prefix in ["отч", "папка/", "a%", "a~", "a", "x/", "/", "日", "-", "a&"]
                {
                    let expected = names.iter().filter(|name| name.starts_with(prefix));
                    let expected: Vec<_> = expected.copied().collect();
                    let found = ways.list(reader, prefix, 100).await;
                    assert_eq!(found, expected, "{on} {reader} {prefix:?}");
                }
            }
            for (at, name) in names.iter().enumerate() {
                let outside = at % 2 == 0;
                ways.delete(outside, name).await;
                assert_eq!(ways.get(!outside, name).await, None, "{on} {name:?}");
            }
            assert_eq!(ways.list(true, "", 100).await, [""; 0], "{on}");
        }
        // Many at once, and names that are not there.
        for name in &names {
            ways.put(false, name, "x").await;
        }
        let path = if on == "kv" {
            "kv/sessions/bulk/delete"
        } else {
            "r2/files/delete"
        };
        let all: Vec<_> = names.iter().copied().chain(["none"]).collect();
        let gone = node.post(&fleet, path, json!(all)).await;
        assert_eq!(gone.json(), gone_of(all.len()), "{on}");
        assert_eq!(ways.list(false, "", 100).await, [""; 0], "{on}");

        let too_long = format!("{longest}x");
        for name in ["", &too_long] {
            let put = node.ask(&fleet, Method::PUT, &ways.path(name), "x").await;
            assert_eq!(put.refusal(), refused(400, "invalid_key"), "{on}");
            let gone = node.post(&fleet, path, json!(["a", name])).await;
            assert_eq!(gone.refusal(), refused(400, "invalid_key"), "{on}");
            let get = node.get(&fleet, &ways.path(name)).await;
            assert_eq!(get.refusal(), refused(400, "invalid_key"), "{on}");
        }
        for wrong in [json!({"keys": ["a"]}), json!([1]), json!("a")] {
            let gone = node.post(&fleet, path, wrong).await;
            assert_eq!(gone.refusal(), refused(400, "invalid_json"), "{on}");
        }
        let most = if on == "kv" { 10_000 } else { 1_000 };
        let gone = node.post(&fleet, path, json!(vec!["k"; most + 1])).await;
        assert_eq!(gone.refusal(), refused(413, "too_many_keys"), "{on}");
        let gone = node.post(&fleet, path, json!([])).await;
        assert_eq!(gone.json(), gone_of(0), "{on}");
    }
}

/// The groups of a list are the ones of the names, not of how the store writes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_text_can_group_a_list_of_objects() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let ways = Ways {
        fleet: &fleet,
        node: &node,
        on: "r2",
    };
    let names = [
        "a~b",
        "c#1",
        "c#2",
        "d//e",
        "d//f/g",
        "p%q",
        "p%r",
        "п;я",
        "папка/ж",
    ];
    for name in names {
        ways.put(false, name, "x").await;
    }
    for (delimiter, group) in [
        ("#", "c#"),
        ("//", "d//"),
        ("%", "p%"),
        (";", "п;"),
        ("/f/", "d//f/"),
        ("~", "a~"),
        ("ка/", "папка/"),
        // Both are in the encoded form of other names.
        ("2", "c#2"),
        ("D", ""),
    ] {
        for limit in [1, 100] {
            let (mut found, mut cursor) = (Vec::new(), String::new());
            loop {
                let path = format!(
                    "r2/files/objects?per_page={limit}&delimiter={}&cursor={}",
                    encoded(delimiter),
                    encoded(&cursor)
                );
                let page = node.get(&fleet, &path).await.json();
                let objects = page["objects"].as_array().unwrap().iter();
                let objects = objects.map(|object| &object["key"]);
                let all = objects.chain(page["delimited"].as_array().unwrap());
                found.extend(all.map(|name| name.as_str().unwrap().to_owned()));
                assert_eq!(page["is_truncated"], page["cursor"].is_string());
                match page["cursor"].as_str() {
                    Some(next) => cursor = next.to_owned(),
                    None => break,
                }
                assert!(found.len() < 20, "{delimiter}: {found:?}");
            }
            let mut expected: Vec<_> = names.to_vec();
            expected.retain(|name| !name.contains(delimiter));
            expected.extend(Some(group).filter(|group| !group.is_empty()));
            expected.sort_unstable();
            found.sort();
            assert_eq!(found, expected, "{delimiter:?}, {limit} to a page");
        }
    }
    let after = format!("r2/files/objects?start_after={}", encoded("d//f/g"));
    let page = node.get(&fleet, &after).await.json();
    let keys = page["objects"].as_array().unwrap().iter();
    let keys: Vec<_> = keys.map(|object| object["key"].as_str().unwrap()).collect();
    assert_eq!(keys, ["p%q", "p%r"], "{page}");
    for limit in ["0", "1001", "x", "-1"] {
        let path = format!("r2/files/objects?per_page={limit}");
        let page = node.get(&fleet, &path).await;
        assert_eq!(page.refusal(), refused(400, "invalid_number"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_record_of_an_object_keeps_every_letter() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let ways = Ways {
        fleet: &fleet,
        node: &node,
        on: "r2",
    };
    let custom = json!({"Owner": "Аня 🙂", "note": "a \"b\"\n", "a b": "", "": "x"});
    let options = json!({"custom_metadata": custom}).to_string();
    let ascii: String = options
        .encode_utf16()
        .map(
            |unit| match char::from_u32(unit.into()).filter(char::is_ascii) {
                Some(letter) => letter.to_string(),
                None => format!("\\u{unit:04x}"),
            },
        )
        .collect();
    let path = "r2/files/objects/o";
    let put = |name: &'static str, value: &[u8]| {
        let request = node.request(&fleet, Method::PUT, path);
        reply(request.header(name, value).body(""))
    };
    let written = put("celld-r2-options", ascii.as_bytes()).await;
    assert_eq!(
        (written.status, &written.json()["custom_metadata"]),
        (200, &custom)
    );
    assert_eq!(written.json()["size"], 0);
    assert_eq!(ways.app(json!({"op": "head", "key": "o"})).await, custom);
    assert_eq!(ways.get(false, "o").await.as_deref(), Some(""));
    let got = node.get(&fleet, path).await;
    assert_eq!((got.status, got.header("content-length")), (200, "0"));
    let record: Value = serde_json::from_str(got.header("celld-r2-object")).unwrap();
    assert_eq!(record["custom_metadata"], custom);
    // The first byte of an empty object is behind its end.
    let range = node
        .request(&fleet, Method::GET, path)
        .header("range", "bytes=0-");
    assert_eq!(reply(range).await.refusal(), refused(416, "invalid_range"));

    let when = "Fri, 15 Jan 2027 08:00:00 GMT";
    assert_eq!(put("expires", when.as_bytes()).await.status, 200);
    let head = reply(node.request(&fleet, Method::HEAD, path)).await;
    assert_eq!(head.header("expires"), when);
    for (name, value, code) in [
        ("expires", "tomorrow", "invalid_header"),
        ("content-type", "text/я", "invalid_header"),
        ("celld-r2-options", options.as_str(), "invalid_header"),
        ("celld-r2-options", "{", "invalid_options"),
        ("celld-r2-options", "[1]", "invalid_options"),
        (
            "celld-r2-options",
            r#"{"custom_metadata":[1]}"#,
            "invalid_options",
        ),
        (
            "celld-r2-options",
            r#"{"custom_metadata":{"a":1}}"#,
            "invalid_options",
        ),
    ] {
        let wrong = put(name, value.as_bytes()).await;
        assert_eq!(wrong.refusal(), refused(400, code), "{name}: {value}");
    }
    let head = reply(node.request(&fleet, Method::HEAD, path)).await;
    assert_eq!(head.header("expires"), when);

    // R2 takes 8,192 bytes of names and values. More never goes to the store.
    let metadata =
        |size: usize| json!({"custom_metadata": {"n": "x".repeat(size - 1)}}).to_string();
    let longest = put("celld-r2-options", metadata(8_192).as_bytes()).await;
    assert_eq!(longest.status, 200);
    fleet.s3.take_calls();
    let refusal = refused(400, "metadata_too_large");
    let over = put("celld-r2-options", metadata(8_193).as_bytes()).await;
    assert_eq!(over.refusal(), refusal);
    let upload = node.request(&fleet, Method::POST, "r2/files/uploads/o");
    let upload = upload.header("celld-r2-options", metadata(8_193));
    assert_eq!(reply(upload).await.refusal(), refusal);
    let options = json!({"customMetadata": {"n": "x".repeat(8_192)}});
    let ask = json!({"op": "put", "key": "o", "value": "", "options": options});
    let error = ways.app(ask).await;
    assert!(
        error["error"].as_str().unwrap().ends_with("(10012)"),
        "{error}"
    );
    let calls = fleet.s3.take_calls();
    assert!(calls.iter().all(|call| !call.key.starts_with("r2/")));

    // A store that takes less says so itself, and that is the same error.
    fleet
        .s3
        .misbehave(|call| match call.key.starts_with("r2/") {
            true => s3::Fault::Deny("MetadataTooLarge"),
            false => s3::Fault::None,
        });
    let small = put("celld-r2-options", metadata(3_000).as_bytes()).await;
    assert_eq!(small.refusal(), refusal);
    let large = node
        .request(&fleet, Method::PUT, path)
        .header("celld-r2-options", metadata(3_000))
        .body(bytes(9 << 20));
    assert_eq!(reply(large).await.refusal(), refusal);
    let upload = node.request(&fleet, Method::POST, "r2/files/uploads/o");
    let upload = upload.header("celld-r2-options", metadata(3_000));
    assert_eq!(reply(upload).await.refusal(), refusal);
}

/// A store that refuses, and one whose answer gets lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_store_never_looks_like_a_success() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let ways = Ways {
        fleet: &fleet,
        node: &node,
        on: "r2",
    };
    ways.put(true, "old", "old").await;
    let failing = |state: &str| (502, "store_failed".to_owned(), state.to_owned());
    let of_r2 = |call: &s3::Call| call.key.starts_with("r2/") || call.op == "DELETE";

    fleet.s3.misbehave(move |call| match of_r2(call) {
        true => s3::Fault::Refuse,
        false => s3::Fault::None,
    });
    let path = |key: &str| format!("r2/files/objects/{key}");
    let (old, new, big) = (path("old"), path("new"), path("large"));
    let (get, page, put, large, gone) = tokio::join!(
        node.get(&fleet, &old),
        node.get(&fleet, "r2/files/objects"),
        node.ask(&fleet, Method::PUT, &new, "x"),
        node.ask(&fleet, Method::PUT, &big, bytes(9 << 20)),
        node.post(&fleet, "r2/files/delete", json!(["old"])),
    );
    assert_eq!(get.refusal(), failing("not_run"));
    assert_eq!(page.refusal(), failing("not_run"));
    assert_eq!(put.refusal(), failing("unknown"));
    assert_ne!(large.refusal().2, "not_run");
    assert_eq!(
        (large.status, large.refusal().1),
        (502, "store_failed".into())
    );
    assert_eq!(gone.refusal(), failing("unknown"));
    fleet.s3.behave();
    assert_eq!(ways.list(true, "", 100).await, ["old"]);
    assert_eq!(fleet.s3.open_uploads(), 0);

    // The write happened and its answer got lost. A write with a condition cannot be
    // repeated inside: the second try would find the first one, and say 412.
    fleet.s3.misbehave(
        |call| match call.key.starts_with("r2/") && call.op == "CAS" {
            true => s3::Fault::Lose,
            false => s3::Fault::None,
        },
    );
    let once = node.request(&fleet, Method::PUT, &path("once"));
    let once = reply(once.header("if-none-match", "*").body("x")).await;
    assert_eq!(once.refusal(), failing("unknown"));
    fleet.s3.behave();
    assert_eq!(ways.get(true, "once").await.as_deref(), Some("x"));

    // An ordinary one is sent again by the node itself.
    let lost = std::sync::atomic::AtomicBool::new(false);
    fleet.s3.misbehave(move |call| {
        let first =
            call.key.starts_with("r2/") && !lost.swap(true, std::sync::atomic::Ordering::Relaxed);
        match first {
            true => s3::Fault::Lose,
            false => s3::Fault::None,
        }
    });
    ways.put(true, "again", "y").await;
    fleet.s3.behave();
    assert_eq!(ways.get(false, "again").await.as_deref(), Some("y"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_request_of_kv_takes_only_what_it_understands() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let put = |body: &str| {
        let body = body.to_owned();
        async {
            node.ask(&fleet, Method::PUT, "kv/sessions/bulk", body)
                .await
        }
    };
    for (body, code) in [
        (r#"{"a":"1"}"#, "invalid_entry"),
        ("[1]", "invalid_entry"),
        (r#"[{"key":"a","value":1}]"#, "invalid_entry"),
        (
            r#"[{"key":"a","value":"?","base64":true}]"#,
            "invalid_entry",
        ),
        (
            r#"[{"key":"a","value":"1","expiration_ttl":59}]"#,
            "invalid_expiration",
        ),
        (r#"[{"key":"a","value":"1"}] x"#, "invalid_json"),
        (r#"[{"key":"a","value":"1"},]"#, "invalid_json"),
        (
            r#"[{"key":"a","value":"1"}{"key":"b","value":"1"}]"#,
            "invalid_json",
        ),
        ("not json", "invalid_entry"),
    ] {
        let wrong = put(body).await;
        assert_eq!(
            (wrong.status, wrong.json()["successful_key_count"].clone()),
            (400, json!(0)),
            "{body}"
        );
        let code_is = wrong.refusal();
        assert!(
            ["invalid_entry", "invalid_json", code].contains(&code_is.1.as_str()),
            "{body}: {code_is:?}"
        );
        assert_eq!(code_is.2, "not_run", "{body}");
    }
    assert_eq!(put("").await.refusal(), refused(400, "invalid_json"));
    for empty in ["[]", " [ ] "] {
        assert_eq!(put(empty).await.json(), done(0), "{empty:?}");
    }
    assert_eq!(node.get(&fleet, "kv/sessions").await.json()["keys"], 0);

    // The last one of two entries with the same key counts, also in one transaction.
    let twice = r#"[{"key":"a \"q\"","value":"1"},{"key":"a \"q\"","value":"AP8=","base64":true,
        "expiration_ttl":3600,"metadata":null},{"key":"","value":""}]"#;
    let twice = twice.replace(r#",{"key":"","value":""}"#, "");
    assert_eq!(put(&twice).await.json(), done(2));
    let got = node
        .get(
            &fleet,
            &format!("kv/sessions/values/{}", encoded("a \"q\"")),
        )
        .await;
    assert_eq!(
        (got.body.as_slice(), got.header("celld-metadata")),
        (&[0, 255][..], "")
    );
    assert!(!got.header("expiration").is_empty());

    for (body, code) in [
        (json!({"key": ["a"]}), "invalid_json"),
        (json!({"keys": [1]}), "invalid_json"),
        (json!({"keys": []}), "too_many_keys"),
        (json!({"keys": vec!["a"; 101]}), "too_many_keys"),
        (json!({"keys": ["a", ""]}), "invalid_key"),
        (json!({"keys": ["a"], "type": "json"}), "invalid_type"),
    ] {
        let get = node
            .post(&fleet, "kv/sessions/bulk/get", body.clone())
            .await;
        assert_eq!(get.refusal(), refused(400, code), "{body}");
    }

    // Two files at a time: nothing of either is lost.
    let file = |name: &str| {
        let entries = (0..3_000).map(|n| json!({"key": format!("{name}{n}"), "value": name}));
        json!(entries.collect::<Vec<_>>()).to_string()
    };
    let (one, two) = (file("one"), file("two"));
    let (one, two) = tokio::join!(put(&one), put(&two));
    assert_eq!((one.json(), two.json()), (done(3_000), done(3_000)));
    assert_eq!(node.get(&fleet, "kv/sessions").await.json()["keys"], 6_001);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_gives_each_message_once_and_as_it_was() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let nothing = json!({
        "backlog_count": 0, "backlog_bytes": 0, "oldest_message_timestamp_ms": 0,
    });
    assert_eq!(node.get(&fleet, "queue/jobs/metrics").await.json(), nothing);
    let peek = node.post(&fleet, "queue/jobs/messages/peek", json!({}));
    assert_eq!(peek.await.json(), json!({"messages": []}));
    let redriven = node
        .post(&fleet, "queue/jobs/redrive", json!(null))
        .await
        .json();
    assert_eq!(redriven["redriven"], 0);

    for (action, body, code) in [
        (
            "messages/batch",
            json!({"messages": [{"body": "?", "content_type": "bytes"}]}),
            "invalid_message",
        ),
        (
            "messages/batch",
            json!({"messages": [{"body": "x", "content_type": "v8"}]}),
            "invalid_message",
        ),
        (
            "messages/batch",
            json!({"messages": [{"content_type": "json"}]}),
            "invalid_json",
        ),
        (
            "messages/batch",
            json!({"messages": [{"body": 1, "delay_seconds": -1}]}),
            "invalid_json",
        ),
        (
            "messages/batch",
            json!({"messages": vec![json!({"body": 1}); 101]}),
            "invalid_batch",
        ),
        ("messages/pull", json!({"batch_size": 0}), "invalid_number"),
        (
            "messages/pull",
            json!({"batch_size": 101}),
            "invalid_number",
        ),
        ("messages/pull", json!({"batch_size": "5"}), "invalid_json"),
        ("messages/pull", json!({"limit": 5}), "invalid_json"),
        (
            "messages/ack",
            json!({"acks": [{"lease_id": "x"}]}),
            "invalid_lease",
        ),
        ("messages/ack", json!({"acks": ["x.1"]}), "invalid_json"),
        ("messages", json!(null), "invalid_json"),
        ("purge", json!({}), "not_confirmed"),
    ] {
        let wrong = node
            .post(&fleet, &format!("queue/jobs/{action}"), body.clone())
            .await;
        assert_eq!(wrong.refusal(), refused(400, code), "{action} {body}");
    }
    assert_eq!(node.get(&fleet, "queue/jobs/metrics").await.json(), nothing);
    let wrong = json!({"settings": {"delivery_delay": 5}}).to_string();
    let wrong = node.ask(&fleet, Method::PATCH, "queue/jobs", wrong).await;
    assert_eq!(wrong.refusal(), refused(400, "invalid_json"));

    let sent = r#"{"messages":[{"body":9007199254740993},{"body":-9223372036854775808},
        {"body":null},{"body":"","content_type":"text"},{"body":"","content_type":"bytes"},
        {"body":"🙂\u0000","content_type":"text"},{"body":{"z":1.0,"a":[]}}]}"#;
    let sent = node
        .ask(&fleet, Method::POST, "queue/jobs/messages/batch", sent)
        .await;
    assert_eq!(sent.json()["metadata"]["metrics"]["backlog_count"], 7);
    let expected = [
        "9007199254740993",
        "-9223372036854775808",
        "null",
        "",
        "",
        "🙂\0",
        r#"{"z":1.0,"a":[]}"#,
    ];
    // Text goes as it is, and any other body as base64.
    let mut expected = expected.map(|body| json!(base64(body.as_bytes())));
    expected[5] = json!("🙂\0");
    let bodies = |reply: Reply| {
        let messages = reply.json()["messages"].as_array().unwrap().clone();
        messages
            .iter()
            .map(|m| m["body"].clone())
            .collect::<Vec<_>>()
    };
    let peek = node.post(&fleet, "queue/jobs/messages/peek", json!({}));
    assert_eq!(bodies(peek.await), expected);
    let pulled = node
        .post(
            &fleet,
            "queue/jobs/messages/pull",
            json!({"batch_size": 100}),
        )
        .await;
    assert_eq!(bodies(pulled), expected);
    let purged = node
        .post(
            &fleet,
            "queue/jobs/purge",
            json!({"delete_messages_permanently": true}),
        )
        .await;
    assert_eq!(purged.status, 200);

    // Four callers at a time take a hundred messages.
    let many: Vec<_> = (0..100).map(|n| json!({"body": n})).collect();
    let sent = node
        .post(
            &fleet,
            "queue/jobs/messages/batch",
            json!({"messages": many}),
        )
        .await;
    assert_eq!(sent.json()["metadata"]["metrics"]["backlog_count"], 100);
    let caller = || async {
        let mut ids = Vec::new();
        loop {
            let pull = node
                .post(&fleet, "queue/jobs/messages/pull", json!({"batch_size": 7}))
                .await
                .json();
            let messages = pull["messages"].as_array().unwrap().clone();
            if messages.is_empty() {
                return ids;
            }
            ids.extend(messages.iter().map(|message| message["id"].to_string()));
        }
    };
    let (a, b, c, d) = tokio::join!(caller(), caller(), caller(), caller());
    let mut ids = [a, b, c, d].concat();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 100);
}

/// What was answered is there after the node is killed, on another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answered_write_outlives_its_node() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("node").await;
    let entries: Vec<_> = (0..2_000)
        .map(|n| json!({"key": format!("k{n}"), "value": "v"}))
        .collect();
    let put = node
        .ask(
            &fleet,
            Method::PUT,
            "kv/sessions/bulk",
            json!(entries).to_string(),
        )
        .await;
    assert_eq!(put.json(), done(2_000));
    let message = json!({"body": "kept", "content_type": "text"});
    assert_eq!(
        node.post(&fleet, "queue/jobs/messages", message)
            .await
            .status,
        200
    );
    node.process.kill().await.unwrap();

    let next = fleet.node("next").await;
    let read = async {
        loop {
            let info = next.get(&fleet, "kv/sessions").await;
            if info.status == 200 {
                return info.json();
            }
            assert_eq!(info.refusal().2, "not_run");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    let info = tokio::time::timeout(Duration::from_secs(90), read).await;
    assert_eq!(info.expect("nobody takes the cell over")["keys"], 2_000);
    assert_eq!(next.backlog(&fleet, "jobs").await, 1);
}

fn unix_ms() -> u64 {
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap();
    now.as_millis() as u64
}

/// The runtime classes of KV and queues need no application. The work of the application
/// comes due while it does not load, and waits until it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_for_data_only_keeps_what_it_takes() {
    let fleet = Fleet::deployed().await;
    let crons = r#"{ "triggers":{"crons":["* * * * *"]}, "name""#;
    let config = CONFIG.replacen("{\n  \"name\"", crons, 1);
    std::fs::write(fleet.root.path().join("wrangler.json"), config).unwrap();
    fleet.deploy(WORKER).await;
    let node = fleet.node("node").await;
    let (value, object) = ("kv/sessions/values/a", "r2/files/objects/a");
    let cron = "kv/sessions/values/cron";
    for path in [value, object, cron] {
        let put = node.ask(&fleet, Method::PUT, path, "before").await;
        assert_eq!(put.status, 200, "{path}");
    }
    drop(node);
    let stopped = unix_ms();
    fleet.deploy("throw new Error('it does not load')").await;
    // The lease of the healthy node has to end.
    tokio::time::sleep(Duration::from_secs(11)).await;
    let node = fleet.node("node").await;
    let health = node.app(&fleet, "/.well-known/celld/health").await;
    assert_eq!(health.json()["reason"], "data_only");

    // A node that has just started can still be without its lease.
    let begun = Instant::now();
    while node.get(&fleet, value).await.status == 503 {
        assert!(begun.elapsed() < Duration::from_secs(20), "it stays closed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let ran = node.get(&fleet, cron).await.body;
    for path in [value, object] {
        assert_eq!(node.get(&fleet, path).await.body, b"before", "{path}");
        let put = node.ask(&fleet, Method::PUT, path, "after").await;
        assert_eq!(put.status, 200, "{path}");
    }
    // Its consumer fails on every message, so both go to `lost` in the end.
    for delay in [0, 2] {
        let message = json!({"body": "kept", "delay_seconds": delay});
        let sent = node.post(&fleet, "queue/mail/messages", message).await;
        assert_eq!(sent.status, 200, "{}", sent.json());
    }
    let pull = json!({"batch_size": 1});
    let pull = node.post(&fleet, "queue/mail/messages/pull", pull).await;
    assert_eq!(pull.refusal(), refused(409, "has_consumer"));
    let other = node.get(&fleet, "queue/other/metrics").await;
    assert_eq!(other.refusal(), refused(404, "no_such_queue"));

    // The delay ends, and a minute of the cron comes.
    let minute = 60_000 - unix_ms() % 60_000;
    tokio::time::sleep(Duration::from_millis(minute.max(2000) + 2000)).await;
    assert_eq!(node.backlog(&fleet, "mail").await, 2);
    assert_eq!(node.backlog(&fleet, "lost").await, 0);
    assert_eq!(node.get(&fleet, cron).await.body, ran);

    drop(node);
    fleet.deploy(WORKER).await;
    let healed = unix_ms();
    let node = fleet.node("node").await;
    let begun = Instant::now();
    while node.get(&fleet, value).await.status == 503 {
        assert!(begun.elapsed() < Duration::from_secs(20), "it stays closed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for path in [value, object] {
        assert_eq!(node.get(&fleet, path).await.body, b"after", "{path}");
    }
    let begun = Instant::now();
    let missed = loop {
        let ran_now = node.get(&fleet, cron).await.body;
        if node.backlog(&fleet, "lost").await == 2 && ran_now != ran {
            break String::from_utf8(ran_now).unwrap().parse::<u64>().unwrap();
        }
        assert!(begun.elapsed() < Duration::from_secs(40), "nobody ran it");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(node.backlog(&fleet, "mail").await, 0);
    assert!(
        (stopped - 60_000..healed).contains(&missed),
        "{stopped} {missed} {healed}"
    );
}
