// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A BLOB of the largest size that a D1 row can hold.

use std::process::Stdio;
use std::time::Duration;

use celld::deploy;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

/// The memory that eight writes and four reads of 2 MB may add to the node,
/// with the arrays that the Worker holds. When a BLOB crossed as an array of
/// numbers, one write of 0.9 MB added 200 MiB.
#[cfg(target_os = "linux")]
const ADDED_MIB: u64 = 300;

const WORKER: &str = r#"
const SIZE = 2_000_000;
const bytes = (seed) => Uint8Array.from({ length: SIZE }, (_, index) => (index * 31 + seed) % 256);
const same = (value, seed) => Array.isArray(value) && value.length === SIZE &&
  value.every((byte, index) => byte === (index * 31 + seed) % 256);

export default {
  async fetch(request, env) {
    const { DB } = env;
    if (new URL(request.url).pathname === "/ready") return new Response("ok");
    await DB.exec("CREATE TABLE kept (id INTEGER PRIMARY KEY, value)");
    const insert = DB.prepare("INSERT INTO kept VALUES (?, ?)");
    for (let id = 0; id < 8; id++) await insert.bind(id, bytes(id).buffer).run();
    const select = DB.prepare("SELECT value FROM kept WHERE id = ?");
    const answer = {
      first: same(await select.bind(1).first("value"), 1),
      all: same((await select.bind(2).all()).results[0].value, 2),
      raw: same((await select.bind(3).raw())[0][0], 3),
      batch: same((await DB.batch([select.bind(4)]))[0].results[0].value, 4),
    };
    // The bytes at the time of bind(), and the elements of a view and not the
    // window under it. An empty BLOB is not NULL.
    const buffer = new Uint8Array([1, 2, 3]);
    const early = insert.bind(100, buffer.buffer);
    buffer[0] = 9;
    await DB.batch([
      early,
      insert.bind(101, new Uint16Array([65, 66])),
      insert.bind(102, [0, 255]),
      insert.bind(103, new ArrayBuffer(0)),
    ]);
    const small = await DB.prepare("SELECT value, typeof(value) FROM kept WHERE id >= 100 ORDER BY id").raw();
    return Response.json({ ...answer, small });
  },
};
"#;

#[cfg(target_os = "linux")]
fn anonymous_mib(pid: u32) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let line = status.lines().find(|line| line.starts_with("RssAnon:"));
    let kib = line.unwrap().split_whitespace().nth(1).unwrap();
    kib.parse::<u64>().unwrap() / 1024
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blob_of_two_megabytes_is_written_and_read() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::write(
        root.join("wrangler.json"),
        r#"{
          "name":"blobs", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01",
          "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
        }"#,
    )
    .unwrap();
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

    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_V8_HEAP_LIMIT_MB", "128")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let address = {
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        loop {
            let line = lines.next_line().await.unwrap().expect("the node exited");
            if let Some(address) = line.strip_prefix("celld listening on ") {
                break address.split_whitespace().next().unwrap().to_owned();
            }
        }
    };
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let get = |path: &'static str| {
        let request = client.get(format!("http://{address}{path}"));
        async move { request.send().await.unwrap().text().await.unwrap() }
    };
    assert_eq!(get("/ready").await, "ok");

    #[cfg(target_os = "linux")]
    let (pid, before) = (child.id().unwrap(), anonymous_mib(child.id().unwrap()));
    #[cfg(target_os = "linux")]
    let peak = tokio::spawn(async move {
        let mut peak = 0;
        loop {
            peak = peak.max(anonymous_mib(pid));
            if peak > before + ADDED_MIB {
                return peak;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let answer = tokio::time::timeout(Duration::from_secs(120), get("/"))
        .await
        .expect("the node did not answer");
    #[cfg(target_os = "linux")]
    if peak.is_finished() {
        let peak = peak.await.unwrap();
        panic!("the node grew from {before} MiB to {peak} MiB");
    }
    let answer: Value = serde_json::from_str(&answer).expect(&answer);
    assert_eq!(
        answer,
        json!({
            "first": true, "all": true, "raw": true, "batch": true,
            "small": [
                [[1, 2, 3], "blob"], [[65, 66], "blob"], [[0, 255], "blob"], [[], "blob"],
            ],
        })
    );
}
