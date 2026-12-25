// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! What the end of an instance does to its transactions, its alarm and its bodies.

mod support;

use std::time::{Duration, Instant};

use futures_util::StreamExt as _;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"ends", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room", "Child"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const encoder = new TextEncoder();
class Base extends DurableObject {
  me = crypto.randomUUID();
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
  }
  add(value) { this.ctx.storage.sql.exec("INSERT INTO kept VALUES (?)", value); }
  async all() {
    const rows = this.ctx.storage.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray();
    const kv = await this.ctx.storage.list();
    return [...rows.map((row) => row.value), ...kv.keys()].join();
  }
  cut(kind) {
    const { storage } = this.ctx;
    const abort = () => this.ctx.abort("cut");
    switch (kind) {
      case "sql": abort(); this.add("late"); break;
      case "kv": abort(); storage.put("late", 1); break;
      case "kv-sync": abort(); storage.kv.put("late", 1); break;
      case "alarm": abort(); storage.setAlarm(Date.now() + 50); break;
      case "tx-sync": storage.transactionSync(() => { this.add("undone"); abort(); }); break;
      case "tx": return storage.transaction(async () => { this.add("undone"); abort(); });
      case "tx-wait": return storage.transaction(async () => { this.add("undone"); abort(); await wait(50); });
      case "block": return this.ctx.blockConcurrencyWhile(async () => { abort(); this.add("late"); });
      case "tx-block": return storage.transaction(async () => {
        this.add("undone");
        this.ctx.blockConcurrencyWhile(async () => { throw new Error("cut"); }).catch(() => {});
        await wait(1);
      });
    }
  }
  // The object answers, and is cut after that.
  later(kind) { setTimeout(() => this.cut(kind), 30); return this.me; }
  async now(kind) { await this.cut(kind); return "not cut"; }
  put() { this.add("kept"); return this.me; }
}
export class Child extends Base { id() { return this.me; } }
export class Room extends Base {
  async alarm() {
    const kind = this.ctx.storage.kv.get("kind");
    if (kind === undefined) return this.add("alarm");
    await this.env.ROOM.getByName("log").rang(Date.now());
    await this.cut(kind);
  }
  rings = [];
  // The time is that of the alarm: this object can be slow to start.
  rang(at) { this.rings.push(at); }
  async fetch(request) {
    const url = new URL(request.url);
    const [, , action, kind] = url.pathname.split("/");
    const child = () => this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
    switch (action) {
      case "me": return new Response(this.me);
      case "all": return new Response(await this.all());
      case "put": this.add("kept"); return new Response(this.me);
      case "timer": setTimeout(() => this.cut(kind), 30); return new Response(this.me);
      case "background": this.ctx.waitUntil(wait(30).then(() => this.cut(kind))); return new Response(this.me);
      case "now": await this.cut(kind); return new Response("not cut", { status: 200 });
      case "abort": this.ctx.abort("cut");
      case "rings": return Response.json(this.rings);
      case "arm": this.ctx.storage.kv.put("kind", kind); await this.ctx.storage.setAlarm(Date.now() + 50); return new Response(this.me);
      case "facet-now": return new Response(await child().now(kind));
      case "facet-later": return new Response(await child().later(kind));
      case "facet-put": return new Response(await child().put());
      case "facet-all": return new Response(await child().all());
      case "facet-me": return new Response(await child().id());
      // An upload that never ends by itself. `kind` receives it.
      case "upload": {
        const body = new ReadableStream({
          async pull(controller) { await wait(20); controller.enqueue(encoder.encode("x".repeat(1000))); },
          cancel() { console.log("source cancelled"); },
        });
        const target = this.env.ROOM.getByName(kind);
        const sent = target.fetch(`http://x/${kind}/receive`, { method: "POST", body });
        if (url.searchParams.has("background")) {
          this.ctx.waitUntil(sent.then((r) => r.text()).then((t) => console.log("upload answered " + t), (e) => console.log("upload failed " + e.message)));
          return new Response(this.me);
        }
        return new Response(await (await sent).text());
      }
      case "receive": {
        let n = 0;
        try {
          for await (const chunk of request.body) {
            if (n === 0) console.log("receiver has read");
            n += chunk.length;
          }
        }
        catch (error) { console.log("receiver of " + (n > 0) + ": " + error.message); this.add("cut body"); throw error; }
        this.add("whole body");
        return new Response("whole");
      }
    }
  }
}
export default {
  async fetch(request, env) {
    const [, name] = new URL(request.url).pathname.split("/");
    if (!name) return new Response("ok");
    const [, , action, kind] = new URL(request.url).pathname.split("/");
    try {
      if (action.startsWith("rpc-")) return new Response(String(await env.ROOM.getByName(name)[action.slice(4)](kind)));
      return await env.ROOM.getByName(name).fetch(request);
    }
    catch (error) { return new Response(error.message, { status: 500 }); }
  },
};
"#;

const LATE: [&str; 9] = [
    "sql", "kv", "kv-sync", "alarm", "tx-sync", "tx", "tx-wait", "block", "tx-block",
];

/// `ctx.abort()` does not come back to the code that calls it, on Cloudflare. So nothing
/// that the code would do next happens, also when the event has answered already.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_written_after_an_abort() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let dev = &dev;
    let whens = [
        "now",
        "timer",
        "background",
        "rpc-now",
        "rpc-later",
        "facet-now",
        "facet-later",
    ];
    let checks = whens.iter().flat_map(|when| {
        LATE.iter().map(move |kind| async move {
            // A facet cannot have an alarm.
            if when.starts_with("facet") && *kind == "alarm" {
                return None;
            }
            let of = if when.starts_with("facet") {
                "facet-"
            } else {
                ""
            };
            let name = format!("{when}-{kind}");
            let first = ask(dev, &format!("/{name}/{when}/{kind}")).await;
            // What comes meanwhile is acknowledged, and so it stays.
            let mut kept = Vec::new();
            for _ in 0..12 {
                match ask(dev, &format!("/{name}/{of}put")).await.0 {
                    200 => kept.push("kept"),
                    0 => break,
                    _ => {}
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let me = after_reset(dev, &format!("/{name}/{of}me"), &first.1)
                .await
                .1;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let all = ask(dev, &format!("/{name}/{of}all")).await.1;
            let wrong = all != kept.join(",") || me == first.1;
            wrong.then(|| {
                format!(
                    "{name}: first {first:?}, reset {}, acknowledged {}, found {all}",
                    me != first.1,
                    kept.len()
                )
            })
        })
    });
    let checks = futures_util::stream::iter(checks).buffered(12);
    let wrong: Vec<_> = checks.filter_map(|wrong| async { wrong }).collect().await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The answer, or none when the object hangs.
async fn ask(dev: &Dev, path: &str) -> (u16, String) {
    let reply = tokio::time::timeout(Duration::from_secs(8), dev.get(path)).await;
    reply.unwrap_or((0, "no answer".into()))
}

/// Who answers once the instance `first` has gone, or the last answer when it stays.
async fn after_reset(dev: &Dev, path: &str, first: &str) -> (u16, String) {
    let started = Instant::now();
    loop {
        let reply = ask(dev, path).await;
        let reset = reply.0 == 200 && reply.1 != first;
        if reset || started.elapsed() > Duration::from_secs(8) {
            return reply;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn logged(dev: &Dev, text: &str, within: Duration) -> Option<Duration> {
    let started = Instant::now();
    while started.elapsed() < within {
        if dev.log().contains(text) {
            return Some(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

/// The sender of a body or its receiver is reset. Neither side waits for the other then,
/// and a part of a body is not taken for the whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_ends_with_either_object() {
    let within = Duration::from_secs(5);
    for (query, end) in [
        ("", "a"),
        ("?background", "a"),
        ("", "b"),
        ("?background", "b"),
    ] {
        let dev = Dev::start(CONFIG, WORKER, &[]).await;
        let path = format!("/a/upload/b{query}");
        let upload = dev.get(&path);
        let ended = async {
            // Both objects have to be in the middle of the body.
            let read = logged(&dev, "receiver has read", Duration::from_secs(20)).await;
            assert!(read.is_some(), "{end}{query}: no upload\n{}", dev.log());
            assert_eq!(dev.get(&format!("/{end}/abort")).await.0, 500);
            Instant::now()
        };
        let (reply, ended) = tokio::join!(upload, ended);
        assert!(
            ended.elapsed() < within,
            "{end}{query}: the caller waited: {reply:?}"
        );
        if end == "a" {
            assert!(
                logged(&dev, "receiver of true", within).await.is_some(),
                "a{query}: {reply:?}\n{}",
                dev.log()
            );
            assert_eq!(dev.get("/b/all").await.1, "cut body");
        } else {
            assert!(
                logged(&dev, "source cancelled", within).await.is_some(),
                "b{query}: {reply:?}\n{}",
                dev.log()
            );
        }
    }
}

/// An alarm that resets its own object is tried again after a pause, and nothing of it is
/// kept. The object serves meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_that_cuts_itself_is_a_failed_alarm() {
    let checks = ["tx", "tx-wait", "tx-block", "tx-sync", "block"].map(|kind| async move {
        let dev = Dev::start(CONFIG, WORKER, &[]).await;
        assert_eq!(ask(&dev, &format!("/a/arm/{kind}")).await.0, 200);
        let started = Instant::now();
        let mut kept = 0;
        while started.elapsed() < Duration::from_secs(7) {
            kept += usize::from(ask(&dev, "/a/put").await.0 == 200);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let all = ask(&dev, "/a/all").await.1;
        let rings: Vec<u64> = serde_json::from_str(&ask(&dev, "/log/rings").await.1).unwrap();
        let pauses: Vec<_> = rings.windows(2).map(|pair| pair[1] - pair[0]).collect();
        let expected = [vec!["kept"; kept], vec!["kind"]].concat().join(",");
        let paced = (2..=4).contains(&rings.len()) && pauses.iter().all(|pause| *pause >= 1_500);
        (all != expected || kept < 30 || !paced)
            .then(|| format!("{kind}: rang after {pauses:?}, acknowledged {kept}, found {all}"))
    });
    let mut wrong = Vec::new();
    for check in checks {
        wrong.extend(check.await);
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Every object moves to a new runtime.
async fn deploy_again(dev: &Dev) {
    let log = dev.log();
    let internal = log.split_once("internal listening on ").unwrap().1;
    let internal = internal.split_whitespace().next().unwrap();
    let url = format!("http://{internal}/reload");
    let reply = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(url)
        .send()
        .await
        .unwrap();
    assert!(reply.status().is_success(), "{:?}", reply.text().await);
}

/// A body that goes out after the answer keeps both objects awake. A deployment ends it,
/// and its receiver does not take the part for the whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_background_upload_outlasts_the_idle_time_and_not_a_deployment() {
    let env = [("CELLD_IDLE_EVICT_S", "1"), ("CELLD_DEPLOY_MAX_AGE_S", "2")];
    let dev = Dev::start(CONFIG, WORKER, &env).await;
    let (status, first) = dev.get("/a/upload/b?background").await;
    assert_eq!(status, 200);
    let receiver = dev.get("/b/me").await.1;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(dev.get("/a/me").await.1, first);
    assert_eq!(dev.get("/b/me").await.1, receiver);
    assert_eq!(dev.get("/b/all").await.1, "");

    deploy_again(&dev).await;
    let cut = logged(&dev, "receiver of true", Duration::from_secs(15)).await;
    assert!(cut.is_some(), "the receiver waits\n{}", dev.log());
    let (a, b) = (ask(&dev, "/a/me").await, ask(&dev, "/b/me").await);
    let all = ask(&dev, "/b/all").await.1;
    assert!(
        a.0 == 200 && a.1 != first && b.0 == 200,
        "{a:?} {b:?}\n{}",
        dev.log()
    );
    assert_ne!(all, "whole body");
}
