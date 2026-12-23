// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An SQL statement that does not end by itself.
//!
//! JavaScript is ended between its instructions, and a statement has none. The
//! statement, its object and its thread were lost until the node stopped.

mod support;

use std::time::{Duration, Instant};

use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"endless", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const ENDLESS = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) ";
const INSERT = ENDLESS + "INSERT INTO kept SELECT x FROM c";
const failure = async (work) => {
  try { await work(); } catch (error) { return error.message; }
  return "no error";
};

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path.startsWith("/object")) return env.ROOM.getByName("room").fetch(request);
    const { DB } = env;
    await DB.exec("CREATE TABLE IF NOT EXISTS kept (x INTEGER)");
    const errors = {
      select: await failure(() => DB.prepare(ENDLESS + "SELECT count(*) FROM c").run()),
      insert: await failure(() => DB.prepare(INSERT).run()),
      exec: await failure(() => DB.exec(INSERT)),
      batch: await failure(() => DB.batch([
        DB.prepare("INSERT INTO kept VALUES (7)"), DB.prepare(INSERT),
      ])),
    };
    return Response.json({ errors, rows: await DB.prepare("SELECT count(*) AS n FROM kept").first("n") });
  },
};

export class Room extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (x INTEGER)");
  }
  rows() { return this.sql.exec("SELECT count(*) AS n FROM kept").one().n; }
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/object/rows": return Response.json(this.rows());
      // SQLite drops the whole transaction, so the object must not go on.
      case "/object/transaction":
        return new Response(await failure(() => this.ctx.storage.transactionSync(() => {
          this.sql.exec("INSERT INTO kept VALUES (7)");
          this.sql.exec(INSERT);
        })));
    }
    this.run = (this.run ?? 0) + 1;
    const second = this.sql.exec(ENDLESS + "SELECT x FROM c WHERE x = 1 OR x < 0");
    second.next();
    const errors = {
      select: await failure(() => this.sql.exec(ENDLESS + "SELECT count(*) FROM c").one()),
      insert: await failure(() => this.sql.exec(INSERT)),
      prefix: await failure(() => this.sql.exec(INSERT + "; SELECT 1")),
      cursor: await failure(() => second.next()),
    };
    return Response.json({ errors, rows: this.rows(), run: this.run });
  }
}
"#;

async fn json(dev: &Dev, path: &str) -> Value {
    let (status, body) = dev.get(path).await;
    assert_eq!(status, 200, "{path}: {body}\n{}", dev.log());
    serde_json::from_str(&body).unwrap()
}

fn assert_all_ended(errors: &Value, limit: &str) {
    for (statement, error) in errors.as_object().unwrap() {
        let error = error.as_str().unwrap();
        assert!(error.contains(limit), "{statement}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_ends_with_the_handler_budget() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_HANDLER_BUDGET_S", "2")]).await;
    // The Worker that called the object has the same budget, so either can be
    // the first to give up. The object must answer again.
    dev.get("/object/transaction").await;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let reply = dev.get("/object/rows").await;
        if reply == (200, "0".into()) {
            break;
        }
        assert!(Instant::now() < deadline, "{reply:?}\n{}", dev.log());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_configured_limit_ends_the_statement_and_nothing_else() {
    let limit = [("CELLD_SQL_STATEMENT_TIMEOUT_MS", "300")];
    let dev = Dev::start(CONFIG, WORKER, &limit).await;

    // The object goes on with the memory that it has.
    for run in [1, 2] {
        let object = json(&dev, "/object").await;
        assert_all_ended(&object["errors"], "time limit of 300 ms");
        assert_eq!(object["rows"], 0, "{object}");
        assert_eq!(object["run"], json!(run), "{object}");
    }

    let database = json(&dev, "/database").await;
    assert_all_ended(&database["errors"], "time limit of 300 ms");
    assert_eq!(database["rows"], 0, "{database}");
}
