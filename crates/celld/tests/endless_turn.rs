// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! JavaScript that never gives the isolate back.
//!
//! The end of the handler budget answered the caller, but the turn went on: its object
//! and every other one of the isolate were lost, and a CPU was busy, until the node
//! stopped.

#[allow(dead_code)]
mod support;

use std::time::{Duration, Instant};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"endless", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "compatibility_flags":["enable_ctx_exports"],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "worker_loaders":[{"binding":"LOADER"}],
  "queues":{"producers":[{"binding":"QUEUE","queue":"work"}],
            "consumers":[{"queue":"work","max_batch_timeout":0,"max_retries":0}]},
  "triggers":{"crons":[CRONS]}
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
// Neither a catch nor a finally keeps it alive.
const spin = () => { for (;;) { try { for (;;) {} } catch {} finally { continue; } } };
const ENDLESS = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";
const SPIN = "for (;;) { try { for (;;) {} } catch {} finally { continue; } }";

export default {
  async fetch(request, env, ctx) {
    const [, room, how] = new URL(request.url).pathname.split("/");
    const load = (code) => env.LOADER.load({
      compatibilityDate: "2026-01-01", mainModule: "main.js", modules: { "main.js": code },
    }).getEntrypoint();
    if (room === "worker") switch (how) {
      case "fetch": spin();
      case "await": await new Promise((done) => setTimeout(done, 10)); spin();
      case "after": ctx.waitUntil(new Promise((done) => setTimeout(done, 10)).then(spin)); break;
      case "queue": await env.QUEUE.send("spin"); break;
      case "loaded":
        return load(`export default { fetch() { ${SPIN} } }`).fetch(request);
      case "module":
        return load(`${SPIN}; export default { fetch() {} }`).fetch(request);
    }
    else if (how === "rpc") return new Response(await env.ROOM.getByName(room).spin());
    else return env.ROOM.getByName(room).fetch(request);
    return new Response("alive");
  },
  queue() { spin(); },
  scheduled() { spin(); },
};
export class Child extends DurableObject { spin() { spin(); } }
export class Room extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.asked = 0;
    if (state.storage.kv.get("spin")) { state.storage.kv.delete("spin"); spin(); }
  }
  spin() { spin(); }
  async fetch(request) {
    const [, , how] = new URL(request.url).pathname.split("/");
    const { storage } = this.ctx;
    switch (how) {
      // Writes without an await between them, which are one transaction on Cloudflare.
      case "halves":
        storage.put("put", 1);
        storage.sql.exec("CREATE TABLE halves (x)");
        storage.sql.exec("INSERT INTO halves VALUES (1)");
        storage.kv.put("kv", 1);
        storage.put("later", 1);
        spin();
      case "whole": storage.transactionSync(() => {
        storage.sql.exec("CREATE TABLE whole (x)");
        storage.kv.put("whole", 1);
        spin();
      });
      case "written": {
        const tables = storage.sql.exec("SELECT name FROM sqlite_schema WHERE name IN ('halves', 'whole')");
        const kept = tables.toArray().map((table) => table.name);
        for (const key of ["put", "kv", "later", "whole"])
          if (await storage.get(key)) kept.push(key);
        return new Response(kept.join());
      }
      case "asked": return new Response(String(++this.asked));
      case "constructor": storage.kv.put("spin", true); this.ctx.abort("again");
      case "statement":
        try { storage.sql.exec(ENDLESS); } catch (error) { return new Response(error.message); }
      case "both": storage.sql.exec(ENDLESS);
      case "long":
        storage.sql.exec("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3000000) SELECT count(*) FROM c");
        break;
      case "fetch": spin();
      case "await": await new Promise((done) => setTimeout(done, 10)); spin();
      case "after": this.ctx.waitUntil(new Promise((done) => setTimeout(done, 10)).then(spin)); break;
      case "timer": setTimeout(spin, 50); break;
      case "alarm": await storage.setAlarm(Date.now()); break;
      case "block": await this.ctx.blockConcurrencyWhile(async () => spin()); break;
      case "transaction": storage.transactionSync(() => { storage.kv.put("half", 1); spin(); });
      case "facet": await this.ctx.facets.get("f", () => ({ class: this.ctx.exports.Child })).spin(); break;
      case "socket": {
        const [client, server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server);
        return new Response(null, { status: 101, webSocket: client });
      }
      case "half": return new Response(String(storage.kv.get("half")));
    }
    return new Response("alive");
  }
  webSocketMessage() { spin(); }
  // The one alarm is over with its end: a failed one would ring again.
  async alarm() {
    if (this.ctx.storage.kv.get("rang")) return;
    this.ctx.storage.kv.put("rang", true);
    spin();
  }
}
"#;

const BUDGET: Duration = Duration::from_secs(4);

/// The CPU time that `celld dev` and its node have used.
fn cpu(dev: &Dev) -> Duration {
    let port = format!("{}", dev.port);
    let ps = std::process::Command::new("ps")
        .args(["-axo", "pid=,ppid=,time=,command="])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&ps.stdout).into_owned();
    let rows: Vec<Vec<&str>> = text
        .lines()
        .map(|l| l.split_whitespace().collect())
        .collect();
    let mut tree: Vec<&str> = rows
        .iter()
        .filter(|row| row.contains(&"--port") && row.contains(&&*port))
        .map(|row| row[0])
        .collect();
    let mut used = 0.0;
    while let Some(pid) = tree.pop() {
        for row in &rows {
            if row[0] == pid {
                used += (row[2].split(':'))
                    .fold(0.0, |sum, part| sum * 60.0 + part.parse::<f64>().unwrap());
            } else if row[1] == pid {
                tree.push(row[0]);
            }
        }
    }
    Duration::from_secs_f64(used)
}

/// The turn that `path` begins ends with the budget. Its object, a neighbour in the
/// isolate and the Worker answer then, and no CPU is busy.
async fn ends(path: &'static str) -> Result<(), String> {
    let budget = [
        ("CELLD_HANDLER_BUDGET_S", "4"),
        ("CELLD_MAX_STATELESS_ISOLATES", "1"),
    ];
    let dev = Dev::start(&CONFIG.replace("CRONS", ""), WORKER, &budget).await;
    let object = format!("/{}/alive", path.split('/').nth(1).unwrap());
    for path in [&*object, "/near/alive", "/worker/alive"] {
        assert_eq!(dev.get(path).await, (200, "alive".into()));
    }
    let started = Instant::now();
    let turn = async { (dev.get(path).await, started.elapsed()) };
    let after = async {
        tokio::time::sleep(BUDGET + Duration::from_secs(4)).await;
        let mut dead = Vec::new();
        for path in [&*object, "/near/alive", "/worker/alive"] {
            let answer = tokio::time::timeout(Duration::from_secs(3), dev.get(path)).await;
            if answer != Ok((200, "alive".into())) {
                dead.push(format!("{path}: {answer:?}"));
            }
        }
        let used = cpu(&dev);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let busy = cpu(&dev) - used;
        if busy > Duration::from_secs(1) {
            dead.push(format!("busy for {busy:?} of 2 s"));
        }
        dead
    };
    let answer = tokio::time::timeout(Duration::from_secs(25), async { tokio::join!(turn, after) });
    match answer.await {
        Ok((_, dead)) if dead.is_empty() => Ok(()),
        Ok((answer, dead)) => Err(format!("{path}: {answer:?}; {}", dead.join("; "))),
        Err(_) => Err(format!("{path}: no answer after 25 s")),
    }
}

async fn start(env: &[(&str, &str)]) -> Dev {
    Dev::start(&CONFIG.replace("CRONS", ""), WORKER, env).await
}

/// The object starts again from its storage, for its memory is half changed. A neighbour
/// in its isolate keeps its own.
#[tokio::test(flavor = "multi_thread")]
async fn the_object_starts_again_and_its_neighbour_does_not() {
    let dev = start(&[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    for asked in ["1", "2"] {
        for path in ["/room/asked", "/near/asked"] {
            assert_eq!(dev.get(path).await, (200, asked.into()));
        }
    }
    assert_eq!(dev.get("/room/transaction").await.0, 500);
    assert_eq!(dev.get("/near/asked").await, (200, "3".into()));
    assert_eq!(dev.get("/room/asked").await, (200, "1".into()));
    assert_eq!(dev.get("/room/half").await, (200, "undefined".into()));
}

/// A statement commits at once, and `put()` waits for the end of the turn. A turn that is
/// cut, by its budget or with the process, leaves the first and not the second. Only a
/// transaction is whole. The caller never hears of a success.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_turn_leaves_half_of_its_writes_outside_a_transaction() {
    let budget = [("CELLD_HANDLER_BUDGET_S", "4")];
    let dev = start(&budget).await;
    for (path, kept) in [("/room/halves", "halves,kv"), ("/room/whole", "halves,kv")] {
        assert_eq!(dev.get(path).await.0, 500, "{path}");
        assert_eq!(dev.get("/room/written").await, (200, kept.into()), "{path}");
    }
}

/// The same for a node that is killed. Nobody was told of these writes, so the node can
/// also have lost some of them or all, but it never has a part of a transaction.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_node_keeps_no_part_of_a_transaction() {
    let dev = start(&[]).await;
    let (halves, whole) = (dev.url.clone(), dev.url.clone());
    let ask =
        |url: String| tokio::spawn(async move { reqwest::get(url).await.map(|r| r.status()) });
    let halves = ask(halves + "/room/halves");
    let whole = ask(whole + "/other/whole");
    tokio::time::sleep(Duration::from_secs(4)).await;
    let dev = dev.kill_and_start_again(&[]).await;
    assert!(halves.await.unwrap().is_err() && whole.await.unwrap().is_err());
    let (status, kept) = dev.get("/room/written").await;
    assert_eq!(status, 200, "{kept}");
    assert!(["", "halves", "halves,kv"].contains(&&*kept), "{kept}");
    assert_eq!(dev.get("/other/written").await, (200, "".into()));
}

/// The constructor has no request of its own, and the next one makes a new instance.
#[tokio::test(flavor = "multi_thread")]
async fn a_constructor_ends_with_its_budget() {
    let dev = start(&[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    assert_eq!(dev.get("/near/asked").await, (200, "1".into()));
    assert_eq!(dev.get("/room/constructor").await.0, 500);
    let started = Instant::now();
    let looped = dev.get("/room/asked").await;
    assert_eq!(looped.0, 500, "{looped:?}");
    assert!(
        started.elapsed() > Duration::from_secs(3),
        "no loop: {looped:?}"
    );
    assert_eq!(dev.get("/room/asked").await, (200, "1".into()));
    assert_eq!(dev.get("/near/asked").await, (200, "2".into()));
}

/// The application gets the error of a statement that has a shorter limit. With the same
/// limit for both the turn ends, or the statement does; the caller gets an error, and the
/// object goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_with_a_limit_of_its_own_does_not_end_the_turn() {
    let own = [
        ("CELLD_HANDLER_BUDGET_S", "8"),
        ("CELLD_SQL_STATEMENT_TIMEOUT_MS", "2000"),
    ];
    let same = [("CELLD_HANDLER_BUDGET_S", "4")];
    let (own, same) = tokio::join!(start(&own), start(&same));
    let (status, text) = own.get("/room/statement").await;
    assert_eq!(status, 200, "{text}");
    assert!(text.contains("time limit of 2000 ms"), "{text}");
    let both = same.get("/room/both").await;
    assert_eq!(both.0, 500, "{both:?}");
    assert_eq!(same.get("/room/alive").await, (200, "alive".into()));
}

/// Sixteen turns of one isolate wait for each other. Together they take longer than the
/// budget and each one alone does not, so none of them is ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_waited_for_its_isolate_is_not_too_long() {
    let dev = start(&[("CELLD_HANDLER_BUDGET_S", "60")]).await;
    dev.get("/o0/long").await;
    let started = Instant::now();
    dev.get("/o0/long").await;
    let one = started.elapsed();
    drop(dev);
    let budget = (one.as_secs_f64() * 4.0).ceil().max(4.0);
    let dev = start(&[("CELLD_HANDLER_BUDGET_S", &budget.to_string())]).await;
    let paths: Vec<String> = (0..16).map(|n| format!("/o{n}/long")).collect();
    futures_util::future::join_all(paths.iter().map(|path| dev.get(path))).await;
    // The budget of a whole call can end before its turn comes. The turn still comes, and
    // keeps the isolate from the next calls for a while, so these can be over too.
    let started = Instant::now();
    for n in 0..16 {
        while dev.get(&format!("/o{n}/asked")).await.0 != 200 {
            assert!(started.elapsed() < Duration::from_secs(60), "{}", dev.log());
        }
    }
    assert!(!dev.log().contains("ended a turn"), "{}", dev.log());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_of_a_websocket_ends_with_its_budget() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dev = start(&[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", dev.port))
        .await
        .unwrap();
    let upgrade = "GET /room/socket HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\n\
                   Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                   Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
    socket.write_all(upgrade.as_bytes()).await.unwrap();
    let mut head = [0; 1024];
    let read = socket.read(&mut head).await.unwrap();
    assert!(head[..read].starts_with(b"HTTP/1.1 101"));
    assert_eq!(dev.get("/near/asked").await, (200, "1".into()));
    // The text "x", masked with zeros.
    socket
        .write_all(&[0x81, 0x81, 0, 0, 0, 0, b'x'])
        .await
        .unwrap();
    tokio::time::sleep(BUDGET + Duration::from_secs(3)).await;
    for (path, asked) in [("/near/asked", "2"), ("/room/asked", "1")] {
        let answer = tokio::time::timeout(Duration::from_secs(5), dev.get(path)).await;
        assert_eq!(answer, Ok((200, asked.into())), "{path}");
    }
}

/// The run of a cron comes at the next full minute, in an isolate of its own. The node is
/// busy with it for the budget and not for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_cron_ends_with_its_budget() {
    let config = CONFIG.replace("CRONS", r#""* * * * *""#);
    let dev = Dev::start(&config, WORKER, &[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    let started = Instant::now();
    let (mut used, mut busy) = (cpu(&dev), 0);
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = cpu(&dev);
        if now - used > Duration::from_millis(200) {
            busy += 1;
            assert!(busy < 15, "the cron does not end");
        } else if busy >= 3 {
            return;
        } else {
            busy = 0;
        }
        used = now;
        let waited = started.elapsed();
        assert!(waited < Duration::from_secs(80), "the cron did not run");
    }
}

/// The application itself loops when it is loaded: the node says so and ends, as with any
/// other application that does not load.
#[tokio::test(flavor = "multi_thread")]
async fn the_top_level_of_the_application_ends_with_its_budget() {
    let worker = "export default { fetch() { return new Response('alive'); } };\nfor (;;) {}";
    let config = r#"{ "name":"top", "main":"index.js", "no_bundle":true,
                      "compatibility_date":"2026-01-01" }"#;
    let budget = [("CELLD_HANDLER_BUDGET_S", "4")];
    let started = tokio::spawn(async move { drop(Dev::start(config, worker, &budget).await) });
    let started = tokio::time::timeout(Duration::from_secs(40), started).await;
    let error = started.expect("the node ends").unwrap_err().into_panic();
    let said = error.downcast_ref::<String>().unwrap();
    assert!(
        said.contains("Script startup exceeded its time limit of 4s."),
        "{said}"
    );
}

async fn all_end(paths: &[&'static str]) {
    let ended = futures_util::future::join_all(paths.iter().map(|path| ends(path))).await;
    let failed: Vec<String> = ended.into_iter().filter_map(Result::err).collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_of_a_worker_ends_with_its_budget() {
    all_end(&[
        "/worker/fetch",
        "/worker/await",
        "/worker/after",
        "/worker/queue",
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_of_a_loaded_worker_ends_with_its_budget() {
    all_end(&["/worker/loaded", "/worker/module"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_of_an_object_ends_with_its_budget() {
    all_end(&["/room/fetch", "/room/await", "/room/rpc", "/room/after"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_no_caller_waits_for_ends_with_its_budget() {
    all_end(&[
        "/room/timer",
        "/room/alarm",
        "/room/block",
        "/room/transaction",
        "/room/facet",
    ])
    .await;
}
