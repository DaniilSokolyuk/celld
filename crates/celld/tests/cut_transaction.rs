// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An event that is cut inside a transaction: by `ctx.abort()`, at the end of the handler
//! budget, or by the CPU limit that a loaded Worker can have. No `catch` of its JavaScript runs, so the host rolls
//! the transaction back. What the next event acknowledges is no part of it.

mod support;

use std::time::Duration;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"cut", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "worker_loaders":[{"binding":"LOADER"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room", "Child"]}]
}"#;

/// The object, its facet, and the facet of a loaded Worker are of this class.
const BASE: &str = r#"
import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const spin = () => { for (;;) {} };
const shared = {};

export class Base extends DurableObject {
  me = crypto.randomUUID();
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  add(value) { this.ctx.storage.sql.exec("INSERT INTO kept VALUES (?)", value); }
  all() {
    const rows = this.ctx.storage.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    return rows.map((row) => row.value).join();
  }
  async run(kind) {
    const { storage } = this.ctx;
    switch (kind) {
      case "abort": return storage.transaction(async () => { this.add("undone"); this.ctx.abort("cut"); });
      case "abort-later":
        return storage.transaction(async () => { this.add("undone"); await wait(20); this.ctx.abort("cut"); });
      case "abort-nested": return storage.transaction(async () => {
        this.add("undone");
        await storage.transaction(async () => { this.add("undone"); await wait(20); this.ctx.abort("cut"); });
      });
      case "abort-sync": return storage.transactionSync(() => { this.add("undone"); this.ctx.abort("cut"); });
      case "cpu": return storage.transaction(async () => { this.add("undone"); await wait(20); spin(); });
      case "cpu-sync": return storage.transactionSync(() => { this.add("undone"); spin(); });
      case "budget": return storage.transaction(async () => { this.add("undone"); await wait(20000); });
      // The rest of this transaction is resumed by a later event.
      case "resumed": return storage.transaction(async () => {
        this.add("undone");
        await new Promise((resolve) => { shared.resume = resolve; });
        this.add("late");
      });
      case "resume": shared.resume(); await wait(50); return this.all();
      case "put": this.add("sql"); await storage.put("key", "kv"); return this.me;
      case "transaction": await storage.transaction(async () => { this.add("async"); await wait(1); });
        storage.transactionSync(() => this.add("sync")); return "ok";
      case "all": return `${this.all()} ${await storage.get("key")}`;
      case "me": return this.me;
    }
  }
}
"#;

const WORKER: &str = r#"
export class Child extends Base {}
export class Room extends Base {
  async fetch(request) {
    const [, , where, kind] = new URL(request.url).pathname.split("/");
    const loaded = () => this.env.LOADER.get("loaded", () => ({
      compatibilityDate: "2026-01-01", mainModule: "loaded.js", modules: { "loaded.js": SOURCE },
      limits: { cpuMs: 300 },
    }));
    const facet = (name, get) => this.ctx.facets.get(name, () => ({ class: get() }));
    const target = where === "facet" ? facet("child", () => this.ctx.exports.Child)
      : where === "loaded" ? facet("loaded", () => loaded().getDurableObjectClass("Base")) : this;
    return new Response(await target.run(kind));
  }
}
export default {
  async fetch(request, env) {
    const [, name] = new URL(request.url).pathname.split("/");
    try { return await env.ROOM.getByName(name).fetch(request); }
    catch (error) { return new Response(error.message, { status: 500 }); }
  },
};
"#;

/// Cut an event of `kind`, write, let the object leave memory, and look.
async fn check(dev: &Dev, place: &str, kind: &str) -> Option<String> {
    let base = format!("/{place}-{kind}/{place}");
    let get = async |action: &str| dev.get(&format!("{base}/{action}")).await;
    let before = get("me").await;
    let cut = get(kind).await;
    let mut put = get("put").await;
    // The caller can hear of the budget before the object does. The object refuses
    // then what waits behind the block that is cut.
    while put.1.contains("critical section ended without releasing") {
        put = get("put").await;
    }
    let transaction = get("transaction").await;
    let resumed = match kind {
        "resumed" => get("resume").await.1,
        _ => String::new(),
    };
    let warm = get("all").await.1;
    tokio::time::sleep(Duration::from_secs(4)).await;
    // All objects wake at once, and on a slow machine that takes longer than the budget. Such
    // an answer says nothing about the rows.
    let mut cold = get("all").await.1;
    for _ in 0..10 {
        if !cold.contains("handler exceeded") {
            break;
        }
        cold = get("all").await.1;
    }
    let expected = "sql,async,sync kv";
    let reset = before.1 != put.1;
    (cut.0 != 500 || !reset || transaction.0 != 200 || warm != expected || cold != expected)
        .then(|| {
            format!("{base}/{kind}: cut {cut:?}, put {put:?}, transaction {transaction:?}, {resumed:?}, {warm:?}, after a sleep {cold:?}")
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_transaction_is_rolled_back_before_the_next_event() {
    let env = [("CELLD_IDLE_EVICT_S", "1"), ("CELLD_HANDLER_BUDGET_S", "2")];
    let source = serde_json::to_string(BASE).unwrap();
    let worker = format!("{BASE}\nconst SOURCE = {source};\n{WORKER}");
    let dev = Dev::start(CONFIG, &worker, &env).await;
    let kinds = [
        "abort",
        "abort-later",
        "abort-nested",
        "abort-sync",
        "budget",
        "resumed",
    ];
    let mut checks = Vec::new();
    for kind in kinds {
        // At the root the budget of the Worker ends first. The block of an object
        // goes on when its caller has left.
        if !["budget", "resumed"].contains(&kind) {
            checks.push(check(&dev, "root", kind));
        }
        checks.push(check(&dev, "facet", kind));
        checks.push(check(&dev, "loaded", kind));
    }
    checks.push(check(&dev, "loaded", "cpu"));
    checks.push(check(&dev, "loaded", "cpu-sync"));
    let failures = futures_util::future::join_all(checks).await;
    let failures: Vec<_> = failures.into_iter().flatten().collect();
    assert!(failures.is_empty(), "{failures:#?}\n{}", dev.log());
}
