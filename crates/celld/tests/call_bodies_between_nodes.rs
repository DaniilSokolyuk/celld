// The test drives two real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A stream given to a Durable Object on another node goes through the tunnel
//! in parts. Neither node has all of it in memory, and a body that breaks off
//! does not look whole to the object.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use celld::deploy;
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
  last = "none";
  async fetch(request) {
    if (request.url.endsWith("/last")) return new Response(this.last);
    let total = 0;
    try {
      for await (const chunk of request.body) total += chunk.byteLength;
      this.last = "whole " + total;
    } catch (error) {
      this.last = "broken";
      throw error;
    }
    return new Response("got " + total);
  }
}
const source = (count, end) => {
  let pulled = 0;
  return new ReadableStream({
    pull(controller) {
      if (pulled++ === count) return end(controller);
      controller.enqueue(new Uint8Array(65536));
    },
  }, { highWaterMark: 0 });
};
export default {
  async fetch(request, env) {
    const cell = env.CELL.getByName("one");
    const path = new URL(request.url).pathname;
    if (path === "/last") return cell.fetch(request);
    const end = path === "/fails"
      ? () => { throw new RangeError("mine"); }
      : (controller) => controller.close();
    const body = source(path === "/large" ? 4800 : 32, end);
    try {
      return await cell.fetch("http://cell/", { method: "POST", body });
    } catch (error) {
      return new Response(`${error.name}: ${error.message}`);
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

/// The memory of one node in MiB.
fn memory(node: &Child) -> usize {
    let ps = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &node.id().unwrap().to_string()])
        .output()
        .unwrap();
    let kib: usize = String::from_utf8_lossy(&ps.stdout).trim().parse().unwrap();
    kib / 1024
}

async fn get(address: &str, path: &str) -> String {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{address}/{path}");
    client.get(url).send().await.unwrap().text().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_crosses_nodes_in_parts() {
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

    let (owner, first) = node(root, "owner").await;
    assert_eq!(get(&first, "last").await, "none");
    let (caller, second) = node(root, "caller").await;
    assert_eq!(get(&second, "some").await, "got 2097152");
    // The object is on the first node, and saw what the second one sent.
    assert_eq!(get(&first, "last").await, "whole 2097152");

    let before = [memory(&caller), memory(&owner)];
    let mut most = before;
    let call = get(&second, "large");
    tokio::pin!(call);
    let answer = loop {
        celld::asyncrt::select! {
            answer = &mut call => break answer,
            () = tokio::time::sleep(Duration::from_millis(30)) => {
                most = [most[0].max(memory(&caller)), most[1].max(memory(&owner))];
            }
        }
    };
    eprintln!("300 MiB to another node: [caller, owner] {before:?} -> {most:?} MiB");
    assert_eq!(answer, "got 314572800");
    for (before, most) in before.into_iter().zip(most) {
        assert!(most < before + 150, "{before} -> {most} MiB");
    }

    assert_eq!(get(&second, "fails").await, "RangeError: mine");
    assert_eq!(get(&first, "last").await, "broken");
}
