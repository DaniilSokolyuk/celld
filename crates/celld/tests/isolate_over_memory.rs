// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An isolate whose heap and buffers are over the limit together is reported, and goes
//! on as before.

mod support;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"heavy", "main":"index.js", "no_bundle":true,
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
  held = [];
  calls = 0;
  async fetch(request) {
    const query = new URL(request.url).searchParams;
    const blocks = (count) => Array.from({ length: count }, () => new Uint8Array(1 << 20).fill(1));
    for (let i = 0; i < Number(query.get("drop")); i++) blocks(1);
    if (query.has("hold")) this.held = blocks(Number(query.get("hold")));
    return new Response(`${this.held.length} of call ${++this.calls}`);
  }
}
"#;

fn lines(dev: &Dev) -> Vec<String> {
    let log = dev.log();
    let lines = log
        .lines()
        .filter(|line| line.contains("isolate_over_memory"));
    lines.map(str::to_string).collect()
}

fn field(line: &str, name: &str) -> u64 {
    let value = line.split(&format!("{name}=")).nth(1).unwrap();
    let digits = value.split(|c: char| !c.is_ascii_digit()).next();
    digits.unwrap().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolate_over_its_memory_is_reported_once_and_goes_on() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_V8_HEAP_LIMIT_MB", "64")]).await;
    // Under the limit, also with what is dead at the end of the turn.
    assert_eq!(dev.get("/a?hold=20").await, (200, "20 of call 1".into()));
    assert_eq!(dev.get("/a?drop=200").await, (200, "20 of call 2".into()));
    assert_eq!(lines(&dev), Vec::<String>::new());
    assert_eq!(dev.get("/a?hold=100").await, (200, "100 of call 3".into()));
    // The object keeps its memory and its instance.
    for call in 4..8 {
        let answer = format!("100 of call {call}");
        assert_eq!(dev.get("/a").await, (200, answer));
    }
    let lines = lines(&dev);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let external = field(&lines[0], "external_bytes");
    assert!(lines[0].contains("script=\"heavy\""), "{lines:?}");
    assert!((100 << 20..130 << 20).contains(&external), "{lines:?}");
    assert!(field(&lines[0], "heap_bytes") < 64 << 20, "{lines:?}");
}
