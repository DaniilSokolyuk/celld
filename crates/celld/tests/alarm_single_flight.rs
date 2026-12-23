// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz
// Corp., Apache-2.0, by way of finitecomputer/celld.

//! One object runs one copy of its alarm at a time, as workerd does, for as
//! long as the handler takes.

// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::{Duration, Instant};

use serde_json::Value;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"alarms", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

/// Each copy writes a time into its own key while it runs, so that copies which
/// ran at once overlap.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  async alarm() {
    const storage = this.ctx.storage;
    const mode = await storage.get("mode");
    const first = (await storage.list({ prefix: "copy-", limit: 1 })).size === 0;
    const key = `copy-${crypto.randomUUID()}`;
    const copy = { start: Date.now(), last: Date.now(), end: null };
    await storage.put(key, copy);
    const beat = setInterval(() => storage.put(key, { ...copy, last: Date.now() }), 200);
    if (mode === "hang") await new Promise(() => {});
    if (mode === "leftover") {
      if (first) await storage.setAlarm(Date.now() + 100);
      setInterval(() => {}, 1);
      return;
    }
    if (mode === "fail") throw new Error("fail");
    await new Promise((resolve) => setTimeout(resolve, 8000));
    clearInterval(beat);
    await storage.put(key, { ...copy, last: Date.now(), end: Date.now() });
  }

  async fetch(request) {
    const mode = new URL(request.url).searchParams.get("arm");
    if (mode) {
      await this.ctx.storage.put("mode", mode);
      await this.ctx.storage.setAlarm(Date.now() + 1000);
    }
    const copies = await this.ctx.storage.list({ prefix: "copy-" });
    return Response.json([...copies.values()].sort((a, b) => a.start - b.start));
  }
}

export default {
  fetch: (request, env) => env.CELL.getByName("cell").fetch(request),
};
"#;

/// Arm the alarm, then ask for its copies until there are enough of them.
async fn copies(
    dev: &Dev,
    mode: &str,
    within: Duration,
    enough: impl Fn(&[Value]) -> bool,
) -> Vec<Value> {
    let started = Instant::now();
    let mut reply = dev.get(&format!("/?arm={mode}")).await;
    loop {
        if reply.0 == 200 {
            let copies: Vec<Value> = serde_json::from_str(&reply.1).unwrap();
            if enough(&copies) {
                return copies;
            }
        }
        assert!(started.elapsed() < within, "{reply:?}\n{}", dev.log());
        tokio::time::sleep(Duration::from_millis(200)).await;
        reply = dev.get("/").await;
    }
}

fn one_at_a_time(copies: &[Value]) -> bool {
    copies
        .windows(2)
        .all(|pair| pair[0]["last"].as_i64() < pair[1]["start"].as_i64())
}

#[tokio::test]
async fn an_alarm_longer_than_the_operation_deadline_runs_once() {
    // Not shorter: the deadline bounds the proof of each write as well.
    let env = [("CELLD_OPERATION_DEADLINE_MS", "2000")];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    copies(&dev, "slow", Duration::from_secs(40), |copies| {
        copies.iter().any(|copy| !copy["end"].is_null())
    })
    .await;
    // A second copy would have started before the first one ended.
    let (_, body) = dev.get("/").await;
    let copies: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(copies.len(), 1, "{copies:?}");
}

#[tokio::test]
async fn an_alarm_that_hangs_ends_at_its_budget_and_runs_again() {
    let env = [
        ("CELLD_OPERATION_DEADLINE_MS", "2000"),
        ("CELLD_HANDLER_BUDGET_S", "4"),
    ];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    let copies = copies(&dev, "hang", Duration::from_secs(40), |copies| {
        copies.len() >= 3
    })
    .await;
    assert!(one_at_a_time(&copies), "{copies:?}");
}

/// The work that a failed handler leaves behind does not hold its retry.
#[tokio::test]
async fn an_alarm_that_fails_runs_again() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    copies(&dev, "fail", Duration::from_secs(20), |copies| {
        copies.len() >= 2
    })
    .await;
}

/// The handler answered, but the entry of the alarm it set does not reach the
/// bucket, and it left a timer that never ends. The budget bounds that too.
#[tokio::test]
async fn an_alarm_whose_entry_fails_does_not_wait_for_ever_for_what_it_left() {
    let env = [("CELLD_HANDLER_BUDGET_S", "4")];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    let (status, body) = dev.get("/?arm=leftover").await;
    assert_eq!(status, 200, "{body}");
    rusqlite::Connection::open(dev.project.path().join(".celld/dev/objects.sqlite3"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON objects WHEN new.key LIKE 'wake/entries/%'
             BEGIN SELECT RAISE(ABORT, 'no entry'); END",
        )
        .unwrap();
    let started = Instant::now();
    loop {
        let (_, body) = dev.get("/").await;
        let copies: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
        if copies.len() == 2 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{body}\n{}",
            dev.log()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        dev.log().contains("wake maintenance deferred"),
        "{}",
        dev.log()
    );
}
