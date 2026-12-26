// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `storage.transaction()` calls that wait for each other on one object.

mod support;

use std::time::{Duration, Instant};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"transactions", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[
    {"name":"CELL","class_name":"Cell"}, {"name":"INIT","class_name":"Init"}
  ]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell","Init"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// Outlives an object that is reset.
const outcomes = {};

export class Cell extends DurableObject {
  log = [];

  add(label, { ms = 0, fail = false } = {}) {
    return this.ctx.storage.transaction(async (txn) => {
      const n = (await txn.get("n")) ?? 0;
      if (ms) await sleep(ms);
      await txn.put("n", n + 1);
      await txn.put(label, n);
      if (fail) throw new Error("rolled back");
    }).then(
      () => { this.log.push(`${label} ok`); },
      (error) => { this.log.push(`${label}: ${error.message}`); },
    );
  }
  async state() {
    const stored = [...await this.ctx.storage.list()].map(([key, value]) => `${key}=${value}`);
    return `${this.log.sort()} | ${stored}`;
  }

  // ---- transactions of one event ----
  async pair() { await Promise.all([this.add("a"), this.add("b")]); }
  // `c` starts in the turn that ends `a`, before `b` wakes.
  async third(fail = false) {
    const a = this.add("a"), b = this.add("b", { fail });
    await a;
    await Promise.all([b, this.add("c")]);
  }
  async background() {
    const job = (async () => { await this.add("a"); await this.add("c"); })();
    this.ctx.waitUntil(job);
    await this.add("b");
    await this.add("d");
    await job;
  }
  // `c` starts outside the callback of `b` while `b` is open.
  async sibling() {
    const b = this.add("b", { ms: 100, fail: true });
    await sleep(30);
    await this.add("c");
    await b;
  }
  third_in_block() { return this.ctx.blockConcurrencyWhile(() => this.third()); }
  // The block must also hold the gate for transactions it does not await.
  async unawaited_in_block() {
    await this.ctx.blockConcurrencyWhile(() => { this.add("a"); this.add("b", { ms: 100 }); });
  }
  async nested() {
    const add = async (txn, n) => txn.put("n", ((await txn.get("n")) ?? 0) + n);
    const { storage } = this.ctx;
    await storage.transaction(async (txn) => {
      await add(txn, 1);
      await storage.transaction((inner) => add(inner, 2));
      await storage.transaction(async (inner) => {
        await add(inner, 100);
        throw new Error("rolled back");
      }).catch(() => {});
      storage.transactionSync(() => storage.kv.put("n", storage.kv.get("n") + 4));
      await new Promise((resolve, reject) => setTimeout(
        () => storage.transaction((inner) => add(inner, 8)).then(resolve, reject), 10));
    });
  }

  // ---- transactions of different events ----
  async hold(ms) { await this.add("held", { ms }); }
  async later(ms) { this.ctx.waitUntil(sleep(ms).then(() => this.add("queued"))); }
  async unawaited(ms) { await sleep(ms); this.add("queued"); }
  async observed(ms, name) {
    this.ctx.waitUntil(sleep(ms)
      .then(() => this.ctx.storage.transaction(() => {}))
      .then(() => { outcomes[name] = "committed"; }, (error) => { outcomes[name] = error.message; }));
  }
  // The transaction starts in the turn of `block`, and queues for its gate.
  async parked() { await new Promise((resolve) => { this.release = resolve; }); await this.add("p"); }
  async block(ms) {
    // The event that parks can come later than this one, on a node that has just started.
    while (!this.release) await sleep(10);
    this.ctx.blockConcurrencyWhile(() => sleep(ms));
    this.release();
  }
  outcome(name) { return outcomes[name] ?? "none"; }

  // Without the public request's id, an event ends as soon as it is idle.
  facet(method, ms) {
    return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }))[method](ms);
  }
}
export class Child extends Cell {}

export class Init extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(() => {
      ctx.storage.transaction((txn) => txn.put("a", 1));
      ctx.storage.transaction(async (txn) => { await sleep(100); await txn.put("b", 1); });
    }).then(() => { this.ready = true; });
  }
  async state() { return `${this.ready} ${[...(await this.ctx.storage.list()).keys()]}`; }
}

export default {
  async fetch(request, env) {
    const [, name, method, ...args] = new URL(request.url).pathname.split("/");
    if (name === "init") return new Response(await env.INIT.getByName(name).state());
    const cell = env.CELL.getByName(name);
    return new Response(await cell[method](...args.map((arg) => JSON.parse(decodeURIComponent(arg)))));
  },
};
"#;

#[tokio::test(flavor = "multi_thread")]
async fn overlapping_transactions_of_one_event_run_in_order() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let run = |call: &'static str, expected: &'static str| {
        let dev = &dev;
        async move {
            let started = Instant::now();
            let (name, _) = call.split_once('/').unwrap_or((call, ""));
            let answer = dev.get(&format!("/{call}")).await;
            let state = dev.get(&format!("/{name}/state")).await;
            // A deadlock ends at the 30-second limit.
            let fast = started.elapsed() < Duration::from_secs(10);
            (answer.0 != 200 || state != (200, expected.to_string()) || !fast)
                .then(|| format!("{call} in {:?}: {answer:?}, {state:?}", started.elapsed()))
        }
    };
    let failures = tokio::join!(
        run("pair/pair", "a ok,b ok | a=0,b=1,n=2"),
        run("third/third", "a ok,b ok,c ok | a=0,b=1,c=2,n=3"),
        run(
            "rollback/third/true",
            "a ok,b: rolled back,c ok | a=0,c=1,n=2"
        ),
        run(
            "background/background",
            "a ok,b ok,c ok,d ok | a=0,b=1,c=2,d=3,n=4"
        ),
        run("sibling/sibling", "b: rolled back,c ok | c=0,n=1"),
        run("block/third_in_block", "a ok,b ok,c ok | a=0,b=1,c=2,n=3"),
        run("drain/unawaited_in_block", "a ok,b ok | a=0,b=1,n=2"),
        run("nested/nested", " | n=15"),
        run("init", "true a,b"),
    );
    let failures: Vec<_> = <[_; 9]>::from(failures).into_iter().flatten().collect();
    assert!(failures.is_empty(), "{failures:#?}");
}

/// An event that has answered must still get its place, whether it is known
/// to a client or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_queued_behind_another_event_commits() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let run = |queued: &'static str, hold: &'static str, state: &'static str| {
        let dev = &dev;
        async move {
            let first = dev.get(queued);
            // The holder starts while the first event sleeps.
            let second = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                dev.get(hold).await
            };
            let answers = tokio::join!(first, second);
            tokio::time::sleep(Duration::from_millis(500)).await;
            let state = dev.get(state).await;
            (state != (200, "held ok,queued ok | held=0,n=2,queued=1".to_string()))
                .then(|| format!("{queued}: {answers:?}, {state:?}"))
        }
    };
    let failures = tokio::join!(
        run("/later/later/400", "/later/hold/1000", "/later/state"),
        run("/loose/unawaited/400", "/loose/hold/1000", "/loose/state"),
        run(
            "/facet-later/facet/%22later%22/400",
            "/facet-later/facet/%22hold%22/1000",
            "/facet-later/facet/%22state%22"
        ),
        run(
            "/facet-loose/facet/%22unawaited%22/400",
            "/facet-loose/facet/%22hold%22/1000",
            "/facet-loose/facet/%22state%22"
        ),
    );
    let failures: Vec<_> = <[_; 4]>::from(failures).into_iter().flatten().collect();
    assert!(failures.is_empty(), "{failures:#?}\n{}", dev.log());
}

/// The block ahead cannot settle when its event is cut inside the callback.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_queued_behind_an_event_that_expires_is_refused() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_HANDLER_BUDGET_S", "2")]).await;
    let queued = dev.get("/expired/observed/400/%22queued%22").await;
    assert_eq!(queued.0, 200, "{queued:?}\n{}", dev.log());
    let held = dev.get("/expired/hold/20000").await;
    assert_eq!(held.0, 500, "{held:?}\n{}", dev.log());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        dev.get("/expired/outcome/%22queued%22").await,
        (
            200,
            "the Durable Object was reset before the transaction started".to_string()
        ),
        "{}",
        dev.log()
    );
}

/// The event of a transaction can expire while the transaction still waits
/// for a gate that another event's block holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_retired_before_it_starts_gives_its_place_back() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_HANDLER_BUDGET_S", "2")]).await;
    let (parked, _) = tokio::join!(dev.get("/retired/parked"), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let blocked = dev.get("/retired/block/3000").await;
        assert_eq!(blocked.0, 200, "{blocked:?}\n{}", dev.log());
    });
    assert!(
        parked.0 == 500 && parked.1.contains("budget"),
        "{parked:?}\n{}",
        dev.log()
    );
    // The block of the other event ends.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // Behind a place that nobody gives back it would end with the budget, and not with 200.
    let started = Instant::now();
    let next = dev.get("/retired/pair").await;
    assert_eq!(next.0, 200, "{next:?}\n{}", dev.log());
    let took = started.elapsed();
    assert!(took < Duration::from_secs(10), "{took:?}");
    assert_eq!(
        dev.get("/retired/state").await,
        (
            200,
            "a ok,b ok,p: the cell event ended before its transaction could start | a=0,b=1,n=2"
                .to_string()
        )
    );
}
