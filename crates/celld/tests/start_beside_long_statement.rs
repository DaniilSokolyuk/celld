// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An object that is not in memory starts while a statement of another one runs.

mod support;

use std::time::{Duration, Instant};

use support::Dev;

const CONFIG: &str = r#"{
  "name":"beside", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "d1_databases":[
    {"binding":"LONG","database_name":"long","database_id":"long"},
    {"binding":"NEW","database_name":"new","database_id":"new"}
  ]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const ENDLESS = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";
export default {
  async fetch(request, env) {
    const [, kind, name] = new URL(request.url).pathname.split("/");
    try {
      if (kind === "room") return await env.ROOM.getByName(name).fetch(request);
      await env[name].prepare(kind === "endless" ? ENDLESS : "SELECT 1").run();
      return new Response("ok");
    } catch (error) { return new Response(error.message, { status: 500 }); }
  },
};
export class Room extends DurableObject {
  fetch() { return new Response("ok"); }
}
"#;

/// The statement has an isolate for longer than the 15 seconds after which the start
/// of an object fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_starts_beside_a_long_statement() {
    let env = [
        ("CELLD_SQL_STATEMENT_TIMEOUT_MS", "20000"),
        ("CELLD_HANDLER_BUDGET_S", "60"),
    ];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    assert_eq!(dev.get("/query/LONG").await, (200, "ok".into()));
    let begun = Instant::now();
    let ask = |path: &'static str, after_ms: u64| {
        let dev = &dev;
        async move {
            tokio::time::sleep(Duration::from_millis(after_ms)).await;
            let asked = Instant::now();
            let answer = dev.get(path).await;
            (path, answer, asked.elapsed())
        }
    };
    // The early ones meet a statement that is not long yet, the others one that is.
    let (long, starts) = tokio::join!(
        ask("/endless/LONG", 0),
        futures_util::future::join_all([
            ask("/room/a", 200),
            ask("/room/b", 400),
            ask("/query/NEW", 2_000),
            ask("/room/c", 2_000),
            ask("/room/d", 4_000),
        ])
    );
    assert!(begun.elapsed() > Duration::from_secs(16), "{long:?}");
    assert_eq!(long.1 .0, 500, "{long:?}");
    for (path, answer, took) in starts {
        assert_eq!(answer, (200, "ok".into()), "{path}\n{}", dev.log());
        assert!(took < Duration::from_secs(8), "{path}: {took:?}");
    }
}
