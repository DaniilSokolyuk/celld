// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/idle`: does the node work, and when does the application run again.

use super::*;

const CONFIG: &str = r#"{
  "name":"idle", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "queues":{
    "producers":[{"binding":"QUEUE","queue":"work"}],
    "consumers":[{"queue":"work","max_batch_size":1,"max_batch_timeout":0}]
  }
}"#;

/// `/<object>/<action>`. The slow work takes four seconds.
const WORKER: &str = r#"
const slow = () => new Promise(done => setTimeout(done, 4000));
export default {
  async fetch(request, env) {
    const [, name, action] = new URL(request.url).pathname.split("/");
    if (action === "queue") { await env.QUEUE.send("x"); return new Response("ok"); }
    return env.ROOM.get(env.ROOM.idFromName(name)).fetch(request);
  },
  queue: slow,
};
export class Room {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const url = new URL(request.url);
    const { storage } = this.state;
    switch (url.pathname.split("/")[2]) {
      case "write": await storage.put("x", Date.now()); break;
      case "tick": this.tick = setInterval(() => {}, 100); break;
      case "quiet": clearInterval(this.tick); break;
      case "alarm": await storage.setAlarm(Date.now() + Number(url.search.slice(1))); break;
      case "no-alarm": await storage.deleteAlarm(); break;
      case "later": this.state.waitUntil(slow()); break;
      case "sleeps": {
        const [client, server] = Object.values(new WebSocketPair());
        this.state.acceptWebSocket(server);
        return new Response(null, { status: 101, webSocket: client });
      }
      case "calls": {
        const answer = await fetch(`http://${url.host}/other/sleeps`,
          { headers: { Upgrade: "websocket" } });
        this.socket = answer.webSocket;
        this.socket.accept();
        break;
      }
      case "hangs-up": this.socket.close(1000, "bye"); break;
    }
    return new Response(`Room:${this.state.id}`);
  }
  alarm() { return slow(); }
  webSocketMessage() {}
  webSocketClose(ws, code) { ws.close(code); }
}"#;

impl Fleet {
    async fn act(&self, node: &Node, path: &str) -> String {
        let answer = self.http.get(format!("{}/{path}", node.public)).send();
        let answer = answer.await.unwrap();
        let status = answer.status();
        let text = answer.text().await.unwrap();
        assert_eq!(status, 200, "{path}: {text}");
        text
    }

    async fn idle(&self, node: &Node) -> Value {
        let (status, body) = self.get(node, "/idle", Some("first")).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    /// The first answer that is wanted.
    async fn idle_until(&self, node: &Node, wanted: impl Fn(&Value) -> bool) -> Value {
        let begun = std::time::Instant::now();
        loop {
            let body = self.idle(node).await;
            if wanted(&body) {
                return body;
            }
            assert!(begun.elapsed() < Duration::from_secs(60), "{body}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn rests(body: &Value) -> bool {
    let work = &body["work"];
    let nothing = ["requests", "sockets", "timers"].iter();
    nothing.clone().all(|kind| work[kind] == 0) && work["since_ms"].is_null()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_kind_of_work_shows() {
    let fleet = Fleet::deployed_with(CONFIG, WORKER).await;
    let node = fleet.node("node").await;
    assert_eq!(fleet.get(&node, "/idle", None).await.0, 401);
    fleet.act(&node, "a/write").await;
    let body = fleet.idle_until(&node, rests).await;
    assert!(body["next_wake_ms"].is_null() && body.get("next_wake_ms").is_some());

    for (begin, end, kind) in [
        ("a/tick", Some("a/quiet"), "timers"),
        ("a/calls", Some("a/hangs-up"), "sockets"),
        ("a/later", None, "requests"),
        ("a/alarm?1", None, "requests"),
        ("a/queue", None, "requests"),
    ] {
        fleet.act(&node, begin).await;
        let works = |body: &Value| body["work"][kind].as_u64().unwrap() > 0;
        let body = fleet.idle_until(&node, works).await;
        let since = body["work"]["since_ms"].as_u64().expect(begin);
        assert!(body.get("next_wake_ms").is_none(), "{begin}: {body}");
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let body = fleet.idle(&node).await;
        assert!(works(&body), "{begin}: {body}");
        assert_eq!(body["work"]["since_ms"], since, "{begin}: {body}");
        if let Some(end) = end {
            fleet.act(&node, end).await;
        }
        fleet.idle_until(&node, rests).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thousand_databases_cost_no_request_and_stay_open() {
    let fleet = Fleet::deployed_with(CONFIG, WORKER).await;
    // The look for lost alarms asks the bucket each minute, and is none of the answers.
    let env = [("CELLD_WAKER_TICK_MS", "3600000")];
    let node = fleet.node_with("node", &env).await;
    for some in (0..1000).collect::<Vec<_>>().chunks(20) {
        let writes = some
            .iter()
            .map(async |n| fleet.act(&node, &format!("{n}/write")).await);
        futures_util::future::join_all(writes).await;
    }
    fleet.idle_until(&node, rests).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before: Value = fleet.get(&node, "/state", None).await.1;
    fleet.s3.take_calls();
    let mut slowest = Duration::ZERO;
    for _ in 0..20 {
        let begun = std::time::Instant::now();
        assert!(rests(&fleet.idle(&node).await));
        slowest = slowest.max(begun.elapsed());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("1000 databases: the slowest answer took {slowest:?}");
    assert!(slowest < Duration::from_secs(1), "{slowest:?}");
    let calls = fleet.s3.take_calls();
    let calls: Vec<_> = (calls.iter())
        // A node reads and writes these on its own: the leases, and each 30 s the
        // deployment and the bundles of its log.
        .filter(|call| {
            let own = ["nodes/", "fleet/", "deploy/current.json", "log/node/"];
            !own.iter().any(|own| call.key.starts_with(own))
        })
        .map(|call| (call.op, call.key.clone()))
        .collect();
    assert_eq!(calls, [], "the answers cost requests");
    let after: Value = fleet.get(&node, "/state", None).await.1;
    assert_eq!(after["occupied"], before["occupied"]);
    // The queue has a cell too.
    assert_eq!(after["occupied"], 1001);
}

/// With no node left, the listing of the bucket tells the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_wake_is_in_the_bucket_without_a_node() {
    let fleet = Fleet::deployed_with(CONFIG, WORKER).await;
    let node = fleet.node("node").await;
    let body = fleet.idle_until(&node, rests).await;
    assert!(body["next_wake_ms"].is_null(), "{body}");
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap();
    let due = now.as_millis() as i64 + 3_600_000;
    fleet.act(&node, "a/alarm?3600000").await;
    // An alarm of this node shows at once.
    let body = fleet.idle_until(&node, rests).await;
    let told = body["next_wake_ms"].as_i64().expect("no time");
    assert!(told <= due + 5_000 && told > due - 60_000, "{told} {due}");
    drop(node);
    let bucket = fleet.s3.open();
    assert_eq!(
        celld::wake::next_wake_ms(&bucket).await.unwrap(),
        Some(told)
    );

    let node = fleet.node("node").await;
    fleet.act(&node, "a/no-alarm").await;
    let begun = std::time::Instant::now();
    while celld::wake::next_wake_ms(&bucket).await.unwrap().is_some() {
        assert!(begun.elapsed() < Duration::from_secs(60), "the entry stays");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cron_is_a_next_wake() {
    let crons = r#""name":"idle", "triggers":{"crons":["0 0 1 1 *"]},"#;
    let config = CONFIG.replace(r#""name":"idle","#, crons);
    let fleet = Fleet::deployed_with(&config, WORKER).await;
    let node = fleet.node("node").await;
    let known = |body: &Value| body["next_wake_ms"].is_i64();
    let body = fleet.idle_until(&node, known).await;
    let midnight = body["next_wake_ms"].as_i64().unwrap() % 86_400_000;
    assert_eq!(midnight, 0, "{body}");
}

/// An import whose file comes slowly and an export that is read slowly, through the node
/// that has the cell and through another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_and_an_export_are_work_on_both_nodes() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let cell = fleet.database(&owner).await;
    let other = fleet.node("other").await;
    // More than the buffers between two nodes and their client hold.
    let made = "CREATE TABLE big (body TEXT);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30000)
        INSERT INTO big SELECT hex(randomblob(500)) FROM n;";
    let (_, end) = fleet.import(&owner, &cell, "id=big", made).await;
    assert_eq!(end["done"], true, "{end}");
    let works = |body: &Value| body["work"]["requests"].as_u64().unwrap() > 0;
    let rest = async || {
        fleet.idle_until(&owner, rests).await;
        fleet.idle_until(&other, rests).await;
    };
    rest().await;

    for (turn, (asked, breaks_off)) in [
        (&owner, false),
        (&owner, true),
        (&other, false),
        (&other, true),
    ]
    .into_iter()
    .enumerate()
    {
        let both = async || {
            for node in [&owner, asked] {
                fleet.idle_until(node, works).await;
                tokio::time::sleep(Duration::from_millis(1200)).await;
                let body = fleet.idle(node).await;
                assert!(works(&body) && body["work"]["since_ms"].is_u64(), "{body}");
            }
        };
        let (file, end) = fleet.slowly(asked, &cell, &format!("turn{turn}")).await;
        let piece = b"CREATE TABLE IF NOT EXISTS slow (x);".to_vec();
        file.send(Ok(piece)).await.unwrap();
        both().await;
        // A look at its state is none, and it does not end the work.
        fleet
            .get(asked, &format!("/data/{cell}"), Some("first"))
            .await;
        match breaks_off {
            true => end.abort(),
            false => {
                drop(file);
                assert_eq!(end.await.unwrap().1["done"], true);
            }
        }
        rest().await;

        let mut export = fleet.export(asked, &cell, "").await;
        export.chunk().await.unwrap().unwrap();
        both().await;
        match breaks_off {
            true => drop(export),
            false => assert!(export.text().await.unwrap().contains("-- complete")),
        }
        rest().await;
    }
}
