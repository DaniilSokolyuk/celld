// The tests drive a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A write into a `TransformStream` waits until somebody reads, as in the
//! standard and in workerd. Without that, a Worker that writes its answer
//! faster than the client reads holds all of it in memory.

use std::time::Duration;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"transforms", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;
const WORKER: &str = include_str!("fixtures/transform-stream/index.js");
const MIB: usize = 1 << 20;

/// How many writes have ended, when the number stands still.
async fn plateau(dev: &Dev) -> String {
    let mut last = String::new();
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let now = dev.get("/progress").await.1;
        if now == last {
            return now;
        }
        last = now;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transform_stream_follows_its_reader() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let (_, body) = dev.get("/").await;
    let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(answer["checks"].as_u64().unwrap() > 20, "{answer}");
    assert_eq!(answer["wrong"], serde_json::json!([]), "{answer:#}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_does_not_read_holds_the_producer() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    dev.get("/progress").await;
    let before = dev.memory();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("{}/stream?count=300", dev.url);

    // The buffers of the sockets take a few.
    let mut response = client.get(&url).send().await.unwrap();
    let stands = plateau(&dev).await;
    let after = dev.memory();
    eprintln!("300 MiB, unread: {stands}, node {before} -> {after} MiB");
    let writes: usize = stands.split(' ').next().unwrap().parse().unwrap();
    assert!(writes < 40, "{stands}");
    assert!(after < before + 100, "{before} -> {after} MiB");

    // It goes on when the client does, and nothing is lost.
    let mut total = 0;
    while let Some(chunk) = response.chunk().await.unwrap() {
        total += chunk.len();
    }
    assert_eq!(total, 300 * MIB);
    assert_eq!(plateau(&dev).await, "300 closed");

    // A client that leaves ends the producer.
    let response = client.get(&url).send().await.unwrap();
    plateau(&dev).await;
    drop(response);
    let stands = plateau(&dev).await;
    assert!(stands.ends_with("failed"), "{stands}");
}
