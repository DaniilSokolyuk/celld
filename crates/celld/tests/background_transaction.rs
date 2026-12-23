// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Work that an event of an object started and did not wait for belongs to the
//! object. It can commit a transaction after the event has ended, as in workerd,
//! and only while the object that started it still runs.

use std::time::{Duration, Instant};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"background", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// Hold the isolate for some 50 ms. The clock stands still meanwhile.
const spin = () => { let x = 0; for (let i = 0; i < 5e7; i++) x += i; return x; };
// The objects of this test share an isolate, and so they share this.
const shared = {};

export class Room extends DurableObject {
  outcome = "nothing";
  add(name) {
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS log (name TEXT)");
    this.ctx.storage.sql.exec("INSERT INTO log VALUES (?)", name);
  }
  // Work that waits for `resume`, and then commits, or fails and rolls back.
  arm(kind) {
    this.outcome = "waiting";
    const resumed = new Promise((resolve) => { this.resume = shared.resume = resolve; });
    const work = (async () => {
      await resumed;
      try {
        await this.ctx.storage.transaction(async () => {
          this.add("one");
          await sleep(100);
          // A nested one, as a library has.
          await this.ctx.storage.transaction(async () => this.add("two"));
          if (kind === "rollback") throw new Error("no");
        });
        this.outcome = "committed";
      } catch (error) {
        this.outcome = "failed: " + error.message;
      }
    })();
    if (kind === "kept") this.ctx.waitUntil(work);
  }
  async fetch(request) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/arm": this.arm(url.searchParams.get("kind")); break;
      case "/arm-slowly": this.arm("kept"); spin(); break;
      case "/resume-slowly": spin(); this.resume(); break;
      // An open socket keeps the context of the event that ended.
      case "/arm-with-socket": {
        const answer = await this.env.ROOM.getByName("tools").fetch("http://tools/socket", {
          headers: { Upgrade: "websocket" },
        });
        this.socket = answer.webSocket;
        this.socket.accept();
        this.arm();
        break;
      }
      case "/socket": {
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        return new Response(null, { status: 101, webSocket: client });
      }
      case "/resume": this.resume(); break;
      // The later event has a transaction of its own at the same time.
      case "/resume-and-commit":
        this.resume();
        await this.ctx.storage.transaction(async () => { this.add("other"); await sleep(50); });
        break;
      case "/resume-inside-block":
        await this.ctx.blockConcurrencyWhile(async () => { this.resume(); await sleep(50); });
        break;
      // Another object, whose events are not of the one that armed.
      case "/resume-foreign": shared.resume(); await sleep(300); break;
      case "/reset":
        shared.old = this;
        await this.ctx.blockConcurrencyWhile(() => { throw new Error("reset"); });
        break;
      case "/resume-old": shared.old.resume(); await sleep(300); break;
      case "/old": return new Response(shared.old.outcome);
      case "/outcome": {
        const { sql } = this.ctx.storage;
        sql.exec("CREATE TABLE IF NOT EXISTS log (name TEXT)");
        const names = sql.exec("SELECT name FROM log ORDER BY rowid").toArray();
        return new Response(this.outcome + " " + names.map((row) => row.name).join());
      }
    }
    return new Response("ok");
  }
}
export default {
  fetch(request, env) {
    return env.ROOM.getByName(new URL(request.url).searchParams.get("n")).fetch(request);
  },
};
"#;

const REFUSED: &str = "failed: the cell event ended before it could acquire an input gate";

/// How the work of the object `name` ended, and the rows that are there.
async fn outcome(node: &Dev, name: &str) -> String {
    let started = Instant::now();
    loop {
        let (_, outcome) = node.get(&format!("/outcome?n={name}")).await;
        if !outcome.starts_with("waiting") || started.elapsed() > Duration::from_secs(5) {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_work_commits_a_transaction() {
    // One isolate for every object.
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    let ok = (200, "ok".to_string());
    let mut failures = Vec::new();
    for (name, arm, resume, expected) in [
        ("plain", "/arm", "/resume", "committed one,two"),
        ("socket", "/arm-with-socket", "/resume", "committed one,two"),
        ("block", "/arm", "/resume-inside-block", "committed one,two"),
        ("rollback", "/arm?kind=rollback", "/resume", "failed: no "),
    ] {
        let arm = arm.replace("/arm?", &format!("/arm?n={name}&"));
        let arm = match arm.contains('?') {
            true => arm,
            false => format!("{arm}?n={name}"),
        };
        assert_eq!(node.get(&arm).await, ok, "{name}");
        // Long enough for the event to end.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(node.get(&format!("{resume}?n={name}")).await, ok, "{name}");
        let outcome = outcome(&node, name).await;
        if outcome != expected {
            failures.push(format!("{name}: {outcome}"));
        }
        // The gate is open, and nobody waits for a place.
        assert_eq!(
            node.get(&format!("/resume-and-commit?n={name}")).await,
            ok,
            "{name}"
        );
    }

    // Two transactions at once, from the background and from the later event.
    for i in 0..20 {
        let name = format!("both{i}");
        assert_eq!(node.get(&format!("/arm?n={name}")).await, ok);
        let resumed = node.get(&format!("/resume-and-commit?n={name}")).await;
        assert_eq!(resumed, ok, "{name}");
        let outcome = outcome(&node, &name).await;
        // One after the other, and never one inside the other.
        if !["committed one,two,other", "committed other,one,two"].contains(&&*outcome) {
            failures.push(format!("{name}: {outcome}"));
        }
    }

    // The event stays for the work, and is idle when the later one comes.
    for i in 0..50 {
        let name = format!("kept{i}");
        let (arm, resume) = (
            format!("/arm?n={name}&kind=kept"),
            format!("/resume?n={name}"),
        );
        assert_eq!(node.get(&arm).await, ok);
        assert_eq!(node.get(&resume).await, ok);
        let outcome = outcome(&node, &name).await;
        if outcome != "committed one,two" {
            failures.push(format!("{name}: {outcome}"));
        }
    }

    // It is found idle while the turn of the later one runs, and ends after it.
    for i in 0..5 {
        let name = format!("idle{i}");
        let (arm, resume) = (
            format!("/arm-slowly?n={name}"),
            format!("/resume-slowly?n={name}"),
        );
        // The object is there, so that both reach it at once.
        node.get(&format!("/outcome?n={name}")).await;
        let (armed, resumed) = tokio::join!(node.get(&arm), async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            node.get(&resume).await
        });
        assert_eq!((armed, resumed), (ok.clone(), ok.clone()));
        let outcome = outcome(&node, &name).await;
        if outcome != "committed one,two" {
            failures.push(format!("{name}: {outcome}"));
        }
    }

    // An event of another object cannot take the gate for it.
    assert_eq!(node.get("/arm?n=armed").await, ok);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(node.get("/resume-foreign?n=foreign").await, ok);
    let foreign = outcome(&node, "armed").await;
    if foreign != format!("{REFUSED} ") {
        failures.push(format!("foreign: {foreign}"));
    }

    // Nor can the next instance of the object take it for the one before.
    assert_eq!(node.get("/arm?n=reset").await, ok);
    assert_eq!(node.get("/reset?n=reset").await.0, 500);
    assert_eq!(node.get("/resume-old?n=reset").await, ok);
    let old = node.get("/old?n=reset").await.1;
    let next = outcome(&node, "reset").await;
    if (old.as_str(), next.as_str()) != (REFUSED, "nothing ") {
        failures.push(format!("reset: {old}, {next}"));
    }
    assert!(failures.is_empty(), "{failures:#?}\n{}", node.log());
}
