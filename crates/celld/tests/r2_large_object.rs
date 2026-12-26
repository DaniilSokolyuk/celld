// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An R2 object whose body takes longer than one request to the object store may.

use std::process::Stdio;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

use s3::{Fault, S3};

const CONFIG: &str = r#"{
  "name":"files", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "r2_buckets":[{"binding":"FILES","bucket_name":"files"}]
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const key = new URL(request.url).pathname.slice(1);
    if (request.method === "GET") return new Response((await env.FILES.get(key)).body);
    await env.FILES.put(key, request.body);
    return new Response("put");
  },
};
"#;

const SIZE: usize = 100 << 20;

fn bytes() -> Vec<u8> {
    (0..SIZE).map(|n| (n * 7 % 251) as u8).collect()
}

/// A node with the object `large`, and its address.
async fn node(root: &std::path::Path, s3: &S3) -> (Child, String) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let command = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command
            .current_dir(root)
            .args(args)
            .args(["--bucket", s3::BUCKET])
            .env_clear()
            .env("CELLD_WATCH", root.join("watch"))
            .env("CELLD_MAX_RSS_MB", "0")
            .env("RUST_LOG", "error")
            .envs(s3.env())
            .kill_on_drop(true);
        command
    };
    let deployed = command(&["deploy", "."]).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&deployed.stderr);
    assert!(deployed.status.success(), "{stderr}");
    let mut node = command(&["--no-control-plane", "--listen", "127.0.0.1:0"]);
    let mut node = node.stdout(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(node.stdout.take().unwrap()).lines();
    let address = async {
        loop {
            let line = lines.next_line().await.unwrap().expect("the node exited");
            if let Some(address) = line.strip_prefix("celld listening on ") {
                break address.split_whitespace().next().unwrap().to_owned();
            }
        }
    };
    let address = tokio::time::timeout(Duration::from_secs(60), address).await;
    let address = address.expect("no node");
    let address = address.trim_start_matches("http://");
    let url = format!("http://{address}/large");
    let put = reqwest::Client::new().put(&url).body(bytes());
    assert_eq!(put.send().await.unwrap().status(), 200);
    (node, url)
}

/// Read the object, with a pause after each MiB.
async fn read(url: &str, pause: Duration) -> Vec<u8> {
    let mut answer = reqwest::get(url).await.unwrap();
    let (mut body, mut rested) = (Vec::with_capacity(SIZE), 0);
    loop {
        match answer.chunk().await {
            Ok(Some(chunk)) => body.extend_from_slice(&chunk),
            Ok(None) => return body,
            Err(error) => panic!("cut after {} bytes: {error:#}", body.len()),
        }
        if body.len() >> 20 > rested {
            rested = body.len() >> 20;
            tokio::time::sleep(pause).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_the_store_breaks_off_arrives_as_a_whole() {
    let root = tempfile::tempdir().unwrap();
    let s3 = S3::serve().await;
    let (_node, url) = node(root.path(), &s3).await;
    s3.misbehave(
        |call| match call.op == "GET" && call.key == "r2/files/large" {
            true => Fault::Break(9 << 20),
            false => Fault::None,
        },
    );
    s3.take_calls();
    assert!(read(&url, Duration::ZERO).await == bytes());
    let calls = s3.take_calls();
    let reads = calls
        .iter()
        .filter(|call| call.op == "GET" && call.key.starts_with("r2/"));
    // Twelve breaks, and no byte is asked for twice.
    assert_eq!(reads.count(), SIZE.div_ceil(9 << 20));
}

/// The client of the store gives a request 15 seconds, and goes on for 30 seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_reader_gets_the_whole_object() {
    let root = tempfile::tempdir().unwrap();
    let s3 = S3::serve().await;
    let (_node, url) = node(root.path(), &s3).await;
    let begun = Instant::now();
    assert!(read(&url, Duration::from_millis(550)).await == bytes());
    assert!(begun.elapsed() > Duration::from_secs(50));
}
