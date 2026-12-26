// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Large values that have gone through an isolate leave the memory of the node. V8 counts
//! their buffers, so the bound holds on every machine and needs no container.

use std::process::Stdio;
use std::time::Duration;

use base64::Engine as _;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

const MIB: usize = 1 << 20;
/// What the isolates may gather before one of them collects.
const LIMIT_MIB: usize = 16;

const CONFIG: &str = r#"{
  "name":"buffers", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "kv_namespaces":[{"binding":"KV","id":"values"}],
  "r2_buckets":[{"binding":"FILES","bucket_name":"files"}],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
  size(bytes) { return bytes.byteLength; }
  sum(...values) { return values.map(sum); }
  async fetch(request) {
    return new Response(String(sum(new Uint8Array(await request.arrayBuffer()))));
  }
}
const sum = (bytes) => new Uint8Array(bytes).reduce((a, b) => a + b, 0);
// Each way out of the isolate, for a value that changes right after the call.
const SENT = {
  KV: async ({ KV }, value, change) => {
    const put = KV.put("changed", value);
    change();
    await put;
    return sum(await KV.get("changed", "arrayBuffer"));
  },
  "a part in KV": async ({ KV }, value, change) => {
    const put = KV.put("changed", value.subarray(value.length / 2));
    change();
    await put;
    return 2 * sum(await KV.get("changed", "arrayBuffer"));
  },
  R2: async ({ FILES }, value, change) => {
    const put = FILES.put("changed", value);
    change();
    await put;
    return sum(await (await FILES.get("changed")).arrayBuffer());
  },
  D1: async ({ DB }, value, change) => {
    const [insert, select] = ["INSERT OR REPLACE INTO t VALUES (1, ?)", "SELECT b FROM t"];
    await DB.exec("CREATE TABLE IF NOT EXISTS t (n INTEGER PRIMARY KEY, b BLOB)");
    const batch = DB.batch([DB.prepare(insert).bind(value), DB.prepare(insert).bind(value)]);
    change();
    await batch;
    return sum((await DB.prepare(select).first()).b);
  },
  RPC: async ({ ROOM }, value, change) => {
    const call = ROOM.get(ROOM.idFromName("a")).sum(value, value);
    change();
    const [one, two] = await call;
    return one === two ? one : `${one} and ${two}`;
  },
  "fetch()": async ({ ROOM }, value, change) => {
    const answer = ROOM.get(ROOM.idFromName("a")).fetch("http://a", { method: "POST", body: value });
    change();
    return Number(await (await answer).text());
  },
};
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const key = url.pathname.slice(1);
    if (key === "changed") {
      const out = {};
      for (const [way, send] of Object.entries(SENT)) for (const size of [100, 300_000]) {
        const value = new Uint8Array(size).fill(1);
        const got = await send(env, value, () => value.fill(2));
        // And the value of the application is still its own.
        out[`${way}, ${size}`] = [got, sum(value)];
      }
      return Response.json(out);
    }
    if (key.startsWith("dies-")) {
      // The heap is full while the bytes of these buffers go out.
      const whole = new Uint8Array(8 << 20).fill(1);
      const sent = [env.KV.put(key, whole), env.FILES.put(key, whole.buffer)];
      sent.push(new Response(whole).arrayBuffer().then((copy) => env.KV.put(`${key}-2`, copy)));
      if (url.searchParams.has("later")) await new Promise((done) => setTimeout(done, 5));
      for (const kept = []; ; ) kept.push({ n: kept.length });
    }
    if (key.startsWith("look-")) {
      const name = key.replace("look", "dies");
      const values = [await env.KV.get(name, "arrayBuffer"), await env.KV.get(`${name}-2`, "arrayBuffer")];
      values.push(await (await env.FILES.get(name))?.arrayBuffer());
      return Response.json(values.map((value) => value && sum(value)));
    }
    if (request.method === "PUT") {
      const value = await request.arrayBuffer();
      if (url.searchParams.has("rpc")) {
        const room = env.ROOM.get(env.ROOM.idFromName("a"));
        return new Response(String(await room.size(value)));
      }
      await env.KV.put(key, value);
      return new Response(String(value.byteLength));
    }
    const value = await env.KV.get(key, "arrayBuffer");
    return new Response(String(value?.byteLength));
  },
};
"#;

struct Node {
    _process: Child,
    _root: tempfile::TempDir,
    _s3: s3::S3,
    http: reqwest::Client,
    public: String,
    internal: String,
}

impl Node {
    async fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let s3 = s3::S3::serve().await;
        std::fs::write(root.path().join("wrangler.json"), CONFIG).unwrap();
        std::fs::write(root.path().join("index.js"), WORKER).unwrap();
        std::fs::write(root.path().join("token"), "secret").unwrap();
        let command = |args: &[&str]| {
            let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
            command
                .current_dir(root.path())
                .args(args)
                .args(["--bucket", s3::BUCKET])
                .env_clear()
                .env("CELLD_WATCH", root.path().join(args[0]))
                .env("CELLD_NODE", "node")
                .env("CELLD_MAX_RSS_MB", "0")
                .env("CELLD_V8_HEAP_LIMIT_MB", "64")
                .env("CELLD_BUFFER_GARBAGE_MB", LIMIT_MIB.to_string())
                .env("CELLD_DATA_TOKEN_FILE", root.path().join("token"))
                .env("RUST_LOG", "error")
                .envs(s3.env())
                .kill_on_drop(true);
            command
        };
        let deployed = command(&["deploy", "."]).output().await.unwrap();
        let stderr = String::from_utf8_lossy(&deployed.stderr);
        assert!(deployed.status.success(), "{stderr}");
        let mut process = command(&["--no-control-plane", "--listen", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
        let (mut public, mut internal) = (None, None);
        let listens = async {
            while public.is_none() || internal.is_none() {
                let line = lines.next_line().await.unwrap().expect("the node exited");
                let address = |prefix| {
                    let rest = line.strip_prefix(prefix)?;
                    let address = rest.split_whitespace().next()?;
                    let address = address.trim_start_matches("http://");
                    Some(format!("http://{address}"))
                };
                public = public.take().or(address("celld listening on "));
                internal = internal.take().or(address("celld internal listening on "));
            }
        };
        let listens = tokio::time::timeout(Duration::from_secs(60), listens).await;
        listens.expect("no node");
        Self {
            _process: process,
            _root: root,
            _s3: s3,
            http: reqwest::Client::new(),
            public: public.unwrap(),
            internal: internal.unwrap(),
        }
    }

    async fn put(&self, path: &str, size: usize) {
        let request = self.http.put(format!("{}/{path}", self.public));
        let reply = request.body(vec![7; size]).send().await.unwrap();
        assert_eq!(reply.text().await.unwrap(), size.to_string(), "{path}");
    }

    async fn get(&self, path: &str, size: usize) {
        let reply = self.http.get(format!("{}/{path}", self.public)).send();
        let text = reply.await.unwrap().text().await.unwrap();
        assert_eq!(text, size.to_string(), "{path}");
    }

    async fn put_from_outside(&self, key: &str, size: usize) {
        let url = format!("{}/data/kv/values/values/{key}", self.internal);
        let request = self.http.put(url).bearer_auth("secret");
        let reply = request.body(vec![7; size]).send().await.unwrap();
        assert_eq!(reply.status(), 200);
    }

    async fn get_from_outside(&self, keys: &[&str], size: usize) {
        let url = format!("{}/data/kv/values/bulk/get", self.internal);
        let ask = json!({"keys": keys, "type": "base64"}).to_string();
        let request = self.http.post(url).bearer_auth("secret").body(ask);
        let values: Value = request.send().await.unwrap().json().await.unwrap();
        let value = base64::engine::general_purpose::STANDARD.encode(vec![7; size]);
        for key in keys {
            assert!(values["values"][key] == value.as_str(), "{key}");
        }
    }

    /// The buffers of all isolates in MiB, and how often one collected for them.
    async fn buffers(&self) -> (usize, u64) {
        let state = self.http.get(format!("{}/state", self.internal)).send();
        let state: Value = state.await.unwrap().json().await.unwrap();
        let isolates = &state["deployment"]["isolates"];
        let mut pools = vec![&isolates["stateless"]];
        for kind in ["cells", "services"] {
            pools.extend(isolates[kind].as_object().unwrap().values());
        }
        let sum = |field: &str| {
            pools
                .iter()
                .map(|pool| pool[field].as_u64().unwrap())
                .sum::<u64>()
        };
        let bytes = sum("external_bytes") as usize;
        (bytes / MIB, sum("buffer_collections"))
    }

    /// The most that stays after a request, however many came before it.
    async fn most(&self, turn: impl AsyncFn(usize), turns: usize) -> usize {
        let mut most = 0;
        for n in 0..turns {
            turn(n).await;
            // Only what stays counts. An isolate that works collects by itself, and a quiet
            // one gets a turn for it after a second.
            let mut left = self.buffers().await.0;
            for _ in 0..30 {
                if left <= LIMIT_MIB {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                left = self.buffers().await.0;
            }
            most = most.max(left);
        }
        most
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_values_leave_the_isolates() {
    let node = Node::start().await;
    let size = 10 * MIB;
    let app = async |n: usize| node.put(&format!("a{}", n % 4), size).await;
    let most = node.most(app, 12).await;
    assert!(most <= LIMIT_MIB + 2, "KV.put(): {most} MiB");
    let app = async |n: usize| node.get(&format!("a{}", n % 4), size).await;
    let most = node.most(app, 12).await;
    assert!(most <= LIMIT_MIB + 2, "KV.get(): {most} MiB");
    let app = async |_| node.put("r?rpc", 20 * MIB).await;
    let most = node.most(app, 8).await;
    assert!(most <= LIMIT_MIB + 2, "RPC: {most} MiB");

    let size = 25 * MIB;
    let outside = async |n: usize| node.put_from_outside(&format!("o{}", n % 2), size).await;
    let most = node.most(outside, 8).await;
    assert!(most <= LIMIT_MIB + 2, "a put from outside: {most} MiB");
    let outside = async |_| node.get_from_outside(&["o0", "o1"], size).await;
    let most = node.most(outside, 6).await;
    assert!(most <= LIMIT_MIB + 2, "bulk/get: {most} MiB");
}

/// Without a pause no isolate is ever quiet, and V8 alone waits for 64 MiB in each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_values_leave_an_isolate_that_works() {
    let node = Node::start().await;
    let size = 10 * MIB;
    node.put("a", size).await;
    let mut most = 0;
    for _ in 0..80 {
        node.get("a", size).await;
        most = most.max(node.buffers().await.0);
    }
    // Up to double the limit a collection waits for ten times what the last one cost. The
    // read that goes over it adds two buffers of its own.
    assert!(most <= 2 * LIMIT_MIB + 24, "{most} MiB");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_values_cost_no_collection() {
    let node = Node::start().await;
    for n in 0..1_500 {
        let key = format!("s{}", n % 50);
        node.put(&key, 1_000).await;
        node.get(&key, 1_000).await;
    }
    assert_eq!(node.buffers().await.1, 0);
}

/// What goes out is what the value was at the call. The copies that went were of bytes that
/// no application can reach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_after_the_call_changes_nothing_that_was_sent() {
    let node = Node::start().await;
    let reply = node.http.get(format!("{}/changed", node.public)).send();
    let text = reply.await.unwrap().text().await.unwrap();
    let sent: Value = serde_json::from_str(&text).unwrap_or_else(|_| panic!("{text}"));
    let sent = sent.as_object().unwrap();
    assert_eq!(sent.len(), 12);
    for (way, found) in sent {
        let size: u64 = way.rsplit(' ').next().unwrap().parse().unwrap();
        assert_eq!(found, &json!([size, 2 * size]), "{way}");
    }
}

/// The store of a buffer outlives its isolate for as long as an upload reads it. So a value
/// is whole or was never written, and the node goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolate_that_ends_in_an_upload_leaves_whole_values() {
    let node = Node::start().await;
    let mut written = 0;
    for turn in 0..8 {
        let later = ["", "?later"][turn % 2];
        let call = node.http.get(format!("{}/dies-{turn}{later}", node.public));
        assert_eq!(call.send().await.unwrap().status(), 503, "{turn}");
    }
    // What still goes out when the isolate has ended has this long.
    tokio::time::sleep(Duration::from_secs(2)).await;
    for turn in 0..8 {
        let look = node.http.get(format!("{}/look-{turn}", node.public));
        let text = look.send().await.unwrap().text().await.unwrap();
        let values: Vec<Option<u64>> = serde_json::from_str(&text).expect(&text);
        assert!(values.iter().flatten().all(|sum| *sum == 8 << 20), "{text}");
        written += values.iter().flatten().count();
    }
    assert!(written > 0);
}
