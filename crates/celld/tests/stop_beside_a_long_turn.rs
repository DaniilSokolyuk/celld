// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An object leaves memory while a neighbour in its isolate runs a long turn.
//!
//! An isolate runs one turn at a time, and the stop of an object needs one.

#[allow(dead_code)]
mod support;

use std::time::{Duration, Instant};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"beside", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export default { fetch(request, env) {
  const [, room] = new URL(request.url).pathname.split("/");
  return env.ROOM.get(env.ROOM.idFromName(room)).fetch(request);
} };
export class Room extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS born (n INTEGER)");
    this.sql.exec("INSERT INTO born VALUES (1)");
  }
  async fetch(request) {
    const rows = Number(new URL(request.url).searchParams.get("rows"));
    if (rows) this.sql.exec(
      `WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < ?)
       SELECT count(*) AS n FROM c`, rows).one();
    return new Response(String(this.sql.exec("SELECT count(*) AS n FROM born").one().n));
  }
}
"#;

/// The idle time of an object in seconds.
const IDLE: &str = "2";

/// Longer than `CELLD_OPERATION_DEADLINE_MS`, 15 seconds.
const TURN: Duration = Duration::from_secs(25);

/// The path that runs a statement of about [`TURN`] on `/long`.
async fn long_turn(dev: &Dev) -> String {
    dev.get("/long").await;
    let started = Instant::now();
    dev.get("/long?rows=3000000").await;
    let rows = 3e6 * TURN.as_secs_f64() / started.elapsed().as_secs_f64();
    format!("/long?rows={}", rows as u64)
}

/// How long a request to a neighbour waits that comes five seconds into the turn, and how
/// often the constructor of the neighbour has run then.
async fn beside(env: &[(&str, &str)]) -> (Duration, String) {
    let dev = Dev::start(CONFIG, WORKER, env).await;
    let path = long_turn(&dev).await;
    assert_eq!(dev.get("/beside").await, (200, "1".into()));
    let (turn, answer) = tokio::join!(dev.get(&path), async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let sent = Instant::now();
        let (status, born) = dev.get("/beside").await;
        (sent.elapsed(), format!("{status} {born}"))
    });
    assert_eq!(turn.0, 200);
    answer
}

/// How often the constructors of four objects in another isolate have run, 14 seconds
/// after their last use, while a long turn runs in the first isolate or not.
async fn elsewhere(busy: bool) -> Vec<String> {
    // Long enough to start all of them before the first one leaves.
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_IDLE_EVICT_S", "6")]).await;
    let path = long_turn(&dev).await;
    // The first isolate takes 32 objects, and `/long` is one of them. The rest come when it
    // is full: objects that start together are placed in any order.
    let names: Vec<String> = (0..40).map(|n| format!("/o{n}")).collect();
    let (first, rest) = names.split_at(31);
    for names in [first, rest] {
        futures_util::future::join_all(names.iter().map(|name| dev.get(name))).await;
    }
    let turn = async {
        if busy {
            assert_eq!(dev.get(&path).await.0, 200);
        }
    };
    let (_, born) = tokio::join!(turn, async {
        tokio::time::sleep(Duration::from_secs(14)).await;
        let mut born = Vec::new();
        for name in &names[36..] {
            born.push(dev.get(name).await.1);
        }
        born
    });
    born
}

/// The isolate is busy for both, so the eviction of an object costs a request that comes
/// meanwhile no time. The object stays in memory: its eviction does not wait for the turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_waits_for_the_turn_and_not_for_the_eviction() {
    let idle = [("CELLD_IDLE_EVICT_S", IDLE)];
    let (evicted, resident) = tokio::join!(beside(&idle), beside(&[]));
    assert_eq!((&*evicted.1, &*resident.1), ("200 1", "200 1"));
    let (more, less) = (evicted.0, resident.0);
    assert!(less > Duration::from_secs(10), "no long turn: {less:?}");
    assert!(more < less + Duration::from_secs(5), "{more:?}, {less:?}");
}

/// The stop of an object needs a turn of its isolate, and an eviction holds one of the four
/// places of the node. Neighbours of a long turn give theirs up instead of waiting for it,
/// and the objects of other isolates leave memory.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_turn_does_not_keep_the_objects_of_other_isolates() {
    let (busy, free) = tokio::join!(elsewhere(true), elsewhere(false));
    assert_eq!(free, ["2"; 4], "without the turn they sleep");
    assert_eq!(busy, ["2"; 4], "beside the turn they do not");
}
