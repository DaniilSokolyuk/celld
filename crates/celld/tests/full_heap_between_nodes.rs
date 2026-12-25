// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives two real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An object on another node fills the heap of its isolate. The caller gets the same
//! error as from an object on its own node.

use std::path::Path;
use std::process::Stdio;

use celld::deploy;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"calls", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Cell extends DurableObject {
  calls = 0;
  look() { return ++this.calls; }
  fill() { for (const kept = []; ;) kept.push({ n: kept.length }); }
  fetch() { return this.fill(); }
}
export default {
  async fetch(request, env) {
    const cell = env.CELL.getByName("one");
    try {
      switch (new URL(request.url).pathname) {
        case "/look": return Response.json(await cell.look());
        case "/rpc": return Response.json(await cell.fill());
        case "/fetch": return await cell.fetch(request);
      }
    } catch (error) {
      const { message, retryable, overloaded, durableObjectReset, remote } = error;
      return Response.json({ message, retryable, overloaded, durableObjectReset, remote });
    }
  },
};
"#;

async fn node(root: &Path, name: &str) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join(name))
        .env("CELLD_NODE", name)
        .env("CELLD_V8_HEAP_LIMIT_MB", "64")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
    while let Some(line) = lines.next_line().await.unwrap() {
        if let Some(address) = line.strip_prefix("celld listening on ") {
            return (child, address.split_whitespace().next().unwrap().to_owned());
        }
    }
    panic!("node {name} exited before listening");
}

async fn get(address: &str, path: &str) -> Value {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let answer = client.get(format!("http://{address}/{path}")).send().await;
    answer.unwrap().json().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_heap_on_another_node_gives_the_same_error() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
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

    let (_owner, first) = node(root, "owner").await;
    assert_eq!(get(&first, "look").await, 1);
    let (_caller, second) = node(root, "caller").await;
    // The object is on the first node, and stays there.
    assert_eq!(get(&second, "look").await, 2);
    for how in ["rpc", "fetch"] {
        let error = get(&second, how).await;
        let expected = json!({
            "message": "Durable Object's isolate exceeded its memory limit and was reset.",
            "overloaded": true, "durableObjectReset": true, "remote": true,
        });
        assert_eq!(error, expected, "{how}");
        assert_eq!(get(&second, "look").await, 1, "the object starts over");
        assert_eq!(get(&first, "look").await, 2, "on its node");
    }
}
