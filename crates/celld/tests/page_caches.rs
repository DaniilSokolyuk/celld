// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The page caches of all databases have one limit, and the idle ones give way.

mod support;

use std::time::{Duration, Instant};

use support::Dev;

const CONFIG: &str = r#"{
  "name":"caches", "main":"index.js", "no_bundle":true,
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
    const { sql } = this.ctx.storage;
    sql.exec("CREATE TABLE IF NOT EXISTS kept (value BLOB)");
    const rows = Number(new URL(request.url).searchParams.get("fill"));
    this.ctx.storage.transactionSync(() => {
      sql.exec(`INSERT INTO kept WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c)
        SELECT randomblob(1000) FROM c LIMIT ?`, rows);
      sql.exec("UPDATE kept SET value = randomblob(1000)");
    });
    return new Response(String(sql.exec("SELECT sum(length(value)) AS n FROM kept").one().n));
  }
}
"#;

/// The caches that a line about a release names, in bytes.
fn field(line: &str, name: &str) -> u64 {
    let (_, value) = line.split_once(&format!("{name}=")).unwrap();
    value.split_whitespace().next().unwrap().parse().unwrap()
}

/// Eight databases of a megabyte and more, with a limit of four for all of them.
/// The transactions of the first one are larger than its cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_databases_give_their_page_caches_back_again_and_again() {
    let env = [
        ("CELLD_SQLITE_CACHE_MAX_MB", "4"),
        ("RUST_LOG", "warn,celld::memory=debug"),
    ];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    for round in 1..=3u64 {
        for room in 0..8 {
            let rows = if room == 0 { 3_000 } else { 1_000 };
            let reply = dev.get(&format!("/r{room}?fill={rows}")).await;
            let bytes = (round * rows * 1_000).to_string();
            assert_eq!(reply, (200, bytes), "room {room}, round {round}");
        }
        let started = Instant::now();
        loop {
            let log = dev.log();
            let mut releases = log
                .lines()
                .filter(|line| line.contains("page_caches_released"));
            let last = releases.next_back().map(|line| {
                let (held, released) = (field(line, "cached"), field(line, "released"));
                (held.saturating_sub(released), field(line, "target"))
            });
            if log.matches("page_caches_released").count() as u64 >= round
                && last.is_some_and(|(left, target)| left <= target)
            {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{last:?}\n{log}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
