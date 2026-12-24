// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A node that sheds frees an isolate as soon as its last object has left.

mod support;

use std::time::{Duration, Instant};

use support::Dev;

const CONFIG: &str = r#"{
  "name":"empty", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export default {
  fetch(request, env) {
    const [, room] = new URL(request.url).pathname.split("/");
    return room ? env.ROOM.getByName(room).fetch(request) : new Response("ok");
  },
};

export class Room extends DurableObject {
  async fetch(request) {
    const blocks = Number(new URL(request.url).searchParams.get("hold"));
    this.held = Array.from({ length: blocks }, () => new Uint8Array(1 << 20).fill(1));
    return new Response("held");
  }
}
"#;

/// The object holds more than the node may use. The node gives it away, and what it
/// has left behind stays in the heap of its isolate until that is freed. The regular
/// maintenance first comes 30 seconds after the start, and the node opens no object
/// before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_sheds_does_not_wait_for_the_maintenance() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_MAX_RSS_MB", "600")]).await;
    assert_eq!(dev.get("/big?hold=700").await, (200, "held".into()));
    let started = Instant::now();
    while !dev.log().contains("isolate freed") {
        assert!(started.elapsed() < Duration::from_secs(10), "{}", dev.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(dev.log().contains("shedding"), "{}", dev.log());
}
