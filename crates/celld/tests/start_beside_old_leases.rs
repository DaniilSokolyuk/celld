// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real `celld` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A node starts beside the leases that the dead nodes of a long time left behind.

use std::process::Stdio;
use std::time::{Duration, Instant};
#[allow(dead_code)]
#[path = "support/counting_s3.rs"]
mod counting_s3;
use celld::deploy;

fn lease(node: &str, expires_ms: u64, state: Option<&str>) -> Vec<u8> {
    let log = state.map(|state| {
        serde_json::json!({
        "state": state, "epoch": 1, "ensemble": [], "tiered": 0, "active": false})
    });
    let mut lease = serde_json::json!({
        "node": node, "expires_ms": expires_ms, "addr": "127.0.0.1:1",
        "probe_public_key": "", "ownership_index_generation": "g1"});
    if let Some(log) = log {
        lease["log"] = log;
    }
    serde_json::to_vec(&lease).unwrap()
}

/// Nobody deletes the lease of a dead node. A start reads each of them once, and it
/// recovers the leader that died last without waiting for the others.
async fn start_beside(old: usize) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    std::fs::write(
        path.join("wrangler.json"),
        r#"{"name":"w","main":"index.js","no_bundle":true,"compatibility_date":"2026-01-01"}"#,
    )
    .unwrap();
    std::fs::write(
        path.join("index.js"),
        "export default { fetch() { return new Response('ok'); } };",
    )
    .unwrap();
    let database = path.join("objects.sqlite3");
    let local = celld::dev::open_local_bucket(&database).unwrap();
    let built = deploy::build(&deploy::Options {
        config: Some(path.to_owned()),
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
    celld::wake_format::ensure_ready(&local).await.unwrap();
    deploy::write(&local, &built).await.unwrap();
    let bucket = counting_s3::Bucket::serve(&database);
    for i in 0..old {
        // Half as a fleet leaves them, and half as a node without a follower does.
        let node = format!("pod-{i:06}");
        let (expires, state) = if i % 2 == 0 {
            (0, Some("sealed"))
        } else {
            (1, None)
        };
        bucket.put_old(format!("nodes/{node}.json"), lease(&node, expires, state));
    }
    // It died with an open log, and its name is the last in the list.
    bucket.put_old(
        "nodes/zz-dead.json".into(),
        lease("zz-dead", 1, Some("open")),
    );
    let started = Instant::now();
    let log = std::fs::File::create(path.join("log")).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(path)
        .args([
            "--no-control-plane",
            "--bucket",
            "celld-dev",
            "--listen",
            "127.0.0.1:0",
        ])
        .env_clear()
        .env("CELLD_WATCH", path.join("node"))
        .env("CELLD_NODE", "node")
        .env("RUST_LOG", "info")
        .env("CELLD_MAX_RSS_MB", "0")
        .envs(bucket.env())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let (mut ready, mut sealed) = (None, None);
    let gets = || bucket.counts().get("GET node").copied().unwrap_or(0);
    while ready.is_none() || sealed.is_none() {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let runs = child.try_wait().unwrap().is_none() && started.elapsed().as_secs() < 90;
        assert!(
            runs,
            "ready {ready:?}, recovered {sealed:?}, {:?}\n{}",
            bucket.counts(),
            std::fs::read_to_string(path.join("log")).unwrap()
        );
        let text = std::fs::read_to_string(path.join("log")).unwrap();
        if let (None, Some(address)) = (
            ready,
            text.lines()
                .find_map(|line| line.strip_prefix("celld listening on ")),
        ) {
            let address = address.split_whitespace().next().unwrap();
            let url = format!("http://{address}/.well-known/celld/health");
            if client
                .get(url)
                .send()
                .await
                .is_ok_and(|answer| answer.status() == 200)
            {
                ready = Some((started.elapsed().as_millis(), gets()));
            }
        }
        let body = String::from_utf8(bucket.body("nodes/zz-dead.json").unwrap()).unwrap();
        if sealed.is_none() && body.contains("sealed") {
            sealed = Some((started.elapsed().as_millis(), gets()));
        }
    }
    // Two passes of the sweep and of the elected node.
    tokio::time::sleep(Duration::from_secs(12)).await;
    let reads = gets();
    eprintln!("{old} old leases: {reads} reads, ready {ready:?}, recovered {sealed:?}");
    assert!((old..old + 60).contains(&reads), "{:?}", bucket.counts());
}

#[test]
fn a_start_reads_each_old_lease_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime.block_on(start_beside(300));
}
