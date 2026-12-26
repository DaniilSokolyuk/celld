// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/leave`: a node goes with its disk, or stays after all.

use std::time::Instant;

use super::s3::Fault;
use super::*;

const CONFIG: &str = r#"{
  "name":"leave", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// `/<object>/<action>`. Every answer claims that it has not run.
const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const name = new URL(request.url).pathname.split("/")[1];
    const answer = await env.ROOM.get(env.ROOM.idFromName(name)).fetch(request);
    if (answer.webSocket) return answer;
    return new Response(answer.body, { headers: { "celld-not-run": "1" } });
  },
};
export class Room {
  constructor(state) {
    this.storage = state.storage;
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS rows (x)");
  }
  async fetch(request) {
    const url = new URL(request.url);
    const n = Number(url.search.slice(1));
    switch (url.pathname.split("/")[2]) {
      case "write": this.sql.exec("INSERT INTO rows VALUES (?)", n); break;
      case "socket": {
        // It does not hibernate, so the object works for as long as the socket is open.
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        return new Response(null, { status: 101, webSocket: client });
      }
      case "alarm": await this.storage.setAlarm(Date.now() + n); break;
      case "rings": return new Response(String(this.rings === true));
      case "slow-alarm":
        await this.storage.put("slow", true);
        await this.storage.setAlarm(Date.now());
        break;
    }
    const { rows } = this.sql.exec("SELECT count(*) AS rows FROM rows").one();
    return new Response(String(rows));
  }
  async alarm() {
    this.rings = true;
    if (await this.storage.get("slow")) await new Promise(done => setTimeout(done, 3000));
    this.rings = false;
    this.sql.exec("INSERT INTO rows VALUES (-1)");
  }
}"#;

impl Fleet {
    async fn leaver() -> Self {
        Self::deployed_with(CONFIG, WORKER).await
    }

    async fn leave(&self, node: &Node, method: &str, query: &str) -> (u16, Value) {
        let url = format!("{}/leave{query}", node.internal);
        let request = self.http.request(method.parse().unwrap(), url);
        let answer = request.bearer_auth("first").send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap())
    }

    /// `None` if celld says that the request has not run.
    async fn ask(&self, node: &Node, path: &str) -> Option<String> {
        let answer = self.http.get(format!("{}/{path}", node.public)).send();
        let answer = answer.await.unwrap();
        let status = answer.status().as_u16();
        let not_run = answer.headers().contains_key("celld-not-run");
        let later = answer.headers().contains_key("retry-after");
        let text = answer.text().await.unwrap();
        match (status, not_run) {
            (200, false) => Some(text),
            (503, true) if later => None,
            _ => panic!("{path}: {status} {not_run} {text}"),
        }
    }

    async fn rows_until(&self, node: &Node, path: &str, rows: &str, within: Duration) {
        let begun = Instant::now();
        loop {
            let answer = self.http.get(format!("{}/{path}", node.public)).send();
            let answer = answer.await.unwrap();
            let status = answer.status();
            let text = answer.text().await.unwrap();
            if status == 200 && text == rows {
                return;
            }
            assert!(begun.elapsed() < within, "{path}: {status} {text}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn waits_for(&self, node: &Node, what: &str) {
        let begun = Instant::now();
        loop {
            let body = self.leave(node, "GET", "").await.1;
            if body["waits_for"]
                .as_str()
                .is_some_and(|step| step.contains(what))
            {
                return;
            }
            assert!(begun.elapsed() < Duration::from_secs(20), "{what}: {body}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// What the lease record of the node says about its log.
    async fn log_of(&self, node: &str) -> Value {
        let record = self.s3.open().get(&format!("nodes/{node}.json")).await;
        let Some((record, _)) = record.unwrap() else {
            return Value::Null;
        };
        serde_json::from_slice::<Value>(&record).unwrap()["log"].take()
    }

    /// Who holds the drain token now.
    async fn token_holder(&self) -> Option<String> {
        let token = self.s3.open().get("drain/token.json").await.unwrap();
        let token: Value = serde_json::from_slice(&token?.0).unwrap();
        (token["expires_ms"] != 0).then(|| token["node"].as_str().unwrap().to_owned())
    }

    fn losses(&self) -> Vec<String> {
        let mut keys = self.s3.keys("");
        keys.retain(|key| key.ends_with(".loss.json"));
        keys
    }

    /// Two nodes whose writes a follower proves.
    async fn pair(&self, env: &[(&str, &str)]) -> [Node; 2] {
        let nodes = [
            self.node_with("a", env).await,
            self.node_with("b", env).await,
        ];
        let begun = Instant::now();
        for (n, node) in nodes.iter().enumerate() {
            loop {
                self.act_on(node, &format!("warm{n}/write?1")).await;
                // The record says so before the first write that a follower proves.
                let log = self.log_of(["a", "b"][n]).await;
                if log["active"] == true {
                    break;
                }
                assert!(begun.elapsed() < Duration::from_secs(60), "{log}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        nodes
    }

    async fn act_on(&self, node: &Node, path: &str) -> String {
        self.ask(node, path).await.expect("the door is closed")
    }
}

fn signal(node: &Node, signal: &str) {
    let pid = node.process.id().unwrap().to_string();
    let sent = std::process::Command::new("kill")
        .args([signal, &pid])
        .status();
    assert!(sent.unwrap().success());
}

fn writes(call: &super::s3::Call) -> bool {
    !call.is_read() && !matches!(call.op, "LIST" | "DELETE")
}

/// The process ends well, and serves nothing until then.
async fn ends(mut node: Node, within: Duration) -> Duration {
    let begun = Instant::now();
    let http = reqwest::Client::new();
    let ended = tokio::time::timeout(within, async {
        loop {
            if let Some(status) = node.process.try_wait().unwrap() {
                return status;
            }
            if let Ok(answer) = http.get(format!("{}/x/read", node.public)).send().await {
                assert_eq!(answer.status(), 503, "the door is open again");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    assert!(ended.await.expect("it does not stop").success());
    begun.elapsed()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_leaves_and_comes_back() {
    let fleet = Fleet::leaver().await;
    let node = fleet.node("node").await;
    assert_eq!(fleet.act_on(&node, "a/write?1").await, "1");
    fleet.act_on(&node, "b/alarm?3000").await;
    let open = json!({"state": "open"});
    assert_eq!(fleet.leave(&node, "GET", "").await, (200, open.clone()));
    assert_eq!(fleet.leave(&node, "DELETE", "").await, (200, open.clone()));
    assert_eq!(fleet.leave(&node, "POST", "?nodes=two").await.0, 400);

    let (status, body) = fleet.leave(&node, "POST", "?nodes=all").await;
    assert_eq!((status, &body["state"]), (200, &json!("left")), "{body}");
    let hold_ms = body["hold_ms"].as_u64().unwrap();
    assert!((50_000..=60_000).contains(&hold_ms), "{body}");
    assert_eq!(fleet.leave(&node, "GET", "").await.1["state"], "left");
    assert_eq!(fleet.ask(&node, "a/read").await, None);

    assert_eq!(fleet.leave(&node, "DELETE", "").await, (200, open));
    assert_eq!(fleet.act_on(&node, "a/write?2").await, "2");
    // The alarm came due without a node to run it, or comes now.
    let within = Duration::from_secs(20);
    fleet.rows_until(&node, "b/read", "1", within).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_nobody_stops_opens_again() {
    let fleet = Fleet::leaver().await;
    let node = fleet
        .node_with("node", &[("CELLD_LEAVE_HOLD_S", "2")])
        .await;
    fleet.act_on(&node, "a/write?1").await;
    // The second caller joins the first one, who can go away.
    let first = fleet.leave(&node, "POST", "?nodes=one");
    let gone = tokio::time::timeout(Duration::from_millis(5), first).await;
    let body = fleet.leave(&node, "POST", "?nodes=all").await.1;
    assert_eq!(body["state"], "left", "{body} {gone:?}");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let body = fleet.leave(&node, "POST", "").await.1;
    assert!(body["hold_ms"].as_u64().unwrap() > 1500, "{body}");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(fleet.ask(&node, "a/read").await, None);
    let within = Duration::from_secs(5);
    fleet.rows_until(&node, "a/write?2", "2", within).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_whose_rows_are_not_in_the_bucket_says_no() {
    let fleet = Fleet::leaver().await;
    let nodes = fleet.pair(&[]).await;
    fleet.s3.misbehave(|call| match writes(call) {
        true if !call.key.starts_with("nodes/") => Fault::Refuse,
        _ => Fault::None,
    });
    fleet.act_on(&nodes[0], "warm0/write?2").await;
    let begun = Instant::now();
    let (_, body) = fleet
        .leave(&nodes[0], "POST", "?nodes=all&within_ms=3000")
        .await;
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "{:?}",
        begun.elapsed()
    );
    assert_eq!(body["state"], "open", "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .starts_with("the time is over: "),
        "{body}"
    );
    eprintln!("{body}");
    fleet.s3.behave();
    let body = fleet.leave(&nodes[0], "POST", "?nodes=all").await.1;
    assert_eq!(body["state"], "left", "{body}");
    assert_eq!(fleet.losses(), [""; 0]);
}

/// The node stays, and its followers acknowledge its writes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_stays_ships_to_its_followers_again() {
    let fleet = Fleet::leaver().await;
    let nodes = fleet.pair(&[]).await;
    let body = fleet.leave(&nodes[0], "POST", "").await.1;
    assert_eq!(body["state"], "left", "{body}");
    assert_eq!(fleet.log_of("a").await["active"], false);
    let open = json!({"state": "open"});
    assert_eq!(fleet.leave(&nodes[0], "DELETE", "").await, (200, open));
    let begun = Instant::now();
    loop {
        // Its cells went to the other node.
        fleet.act_on(&nodes[0], "new/write?1").await;
        fleet.act_on(&nodes[0], "warm0/write?1").await;
        let logs = [fleet.log_of("a").await, fleet.log_of("b").await];
        if logs[0]["active"] == true && logs[0]["epoch"].as_u64().unwrap() > 1 {
            break;
        }
        assert!(begun.elapsed() < Duration::from_secs(60), "{logs:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!(
        "the followers acknowledge again after {:?}",
        begun.elapsed()
    );
}

/// A leave that ends in the middle of the handoff leaves no drain token behind, whether
/// it was taken back or its time was over. The next node that stops does not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leave_that_is_taken_back_gives_the_drain_token_back() {
    let fleet = Fleet::leaver().await;
    let [a, b] = fleet.pair(&[]).await;
    let refuse = || {
        fleet
            .s3
            .misbehave(|call| match writes(call) && call.key.contains("cells/") {
                true => Fault::Refuse,
                false => Fault::None,
            });
    };
    fleet.act_on(&a, "kept/write?1").await;
    refuse();
    let taken_back = async {
        fleet.waits_for(&a, "cells and").await;
        assert_eq!(fleet.token_holder().await.as_deref(), Some("a"));
        fleet.leave(&a, "DELETE", "").await
    };
    let ((_, said), _) = tokio::join!(fleet.leave(&a, "POST", "?nodes=one"), taken_back);
    assert_eq!(said, json!({"state": "open", "error": "it was taken back"}));
    assert_eq!(fleet.token_holder().await, None);

    let said = fleet.leave(&a, "POST", "?nodes=one&within_ms=3000").await.1;
    assert_eq!(said["state"], "open", "{said}");
    assert_eq!(fleet.token_holder().await, None);
    fleet.s3.behave();
    signal(&b, "-TERM");
    let took = ends(b, Duration::from_secs(10)).await;
    eprintln!("the other node stopped in {took:?}");
}

/// A stop takes over from where the leave stands, and opens no door.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_takes_over_from_each_step() {
    let steps = ["an alarm runs", "cells and", "last copy", "left"];
    let runs = steps.map(async |step| {
        let fleet = Fleet::leaver().await;
        let [a, b] = fleet.pair(&[("CELLD_SHUTDOWN_TOTAL_MS", "20000")]).await;
        fleet.act_on(&a, "kept/write?1").await;
        let refuse = |prefix: &'static str| {
            fleet.s3.misbehave(move |call| {
                match writes(call) && call.key.contains(prefix) {
                    true => Fault::Refuse,
                    false => Fault::None,
                }
            });
        };
        match step {
            "an alarm runs" => {
                fleet.act_on(&a, "slow/slow-alarm").await;
                // It rings for three seconds.
                let begun = Instant::now();
                while fleet.act_on(&a, "slow/rings").await != "true" {
                    assert!(begun.elapsed() < Duration::from_secs(20), "no alarm");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            "cells and" => refuse("cells/"),
            // The rows of the partner stay on the disk of this node.
            "last copy" => {
                refuse("log/b/");
                fleet.act_on(&b, "warm1/write?2").await;
            }
            _ => {}
        }
        // With one node the cells go under the drain token, which the stop needs too.
        let nodes = if step == "cells and" { "?nodes=one" } else { "?nodes=all" };
        let call = fleet.leave(&a, "POST", nodes);
        let waits = async {
            match step {
                "left" => tokio::time::sleep(Duration::from_secs(30)).await,
                step => fleet.waits_for(&a, step).await,
            }
        };
        celld::asyncrt::select! {
            (_, body) = call => assert_eq!((step, &body["state"]), ("left", &json!("left")), "{body}"),
            () = waits => assert_ne!(step, "left"),
        }
        if step == "cells and" {
            assert_eq!(fleet.token_holder().await.as_deref(), Some("a"));
        }
        signal(&a, "-TERM");
        let begun = Instant::now();
        loop {
            let url = format!("{}/leave", a.internal);
            let answer = fleet.http.delete(url).bearer_auth("first").send().await;
            // The process can be gone already.
            let Ok(answer) = answer else { break };
            if answer.status() == 409 {
                let body: Value = answer.json().await.unwrap();
                assert_eq!(body["state"], "stopping", "{step}: {body}");
                break;
            }
            assert!(begun.elapsed() < Duration::from_secs(5), "{step}: not too late");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        fleet.s3.behave();
        let took = ends(a, Duration::from_secs(25)).await;
        eprintln!("{step}: the stop took {took:?}");
        std::fs::remove_dir_all(fleet.root.path().join("a")).unwrap();
        fleet.rows_until(&b, "kept/read", "1", Duration::from_secs(20)).await;
        if step == "last copy" {
            fleet.rows_until(&b, "warm1/read", "2", Duration::from_secs(20)).await;
        }
        assert_eq!(fleet.losses(), [""; 0], "{step}");
    });
    // Two pairs at a time: the machine is shared.
    let [one, two, three, four] = runs;
    tokio::join!(one, two);
    tokio::join!(three, four);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pair_that_left_and_was_killed_leaves_nothing_to_rescue() {
    killed_after_the_yes(true).await;
}

/// The partner lives, and is lost right after the node that left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_left_needs_no_partner_to_rescue_it() {
    killed_after_the_yes(false).await;
}

/// The nodes are killed together with their disks. Their logs are open, and nobody
/// finds anything to rescue in them.
async fn killed_after_the_yes(both_leave: bool) {
    const TTL: Duration = Duration::from_secs(5);
    let fleet = Fleet::leaver().await;
    let [a, b] = fleet.pair(&[("CELLD_TTL_MS", "5000")]).await;
    fleet.act_on(&a, "x/write?1").await;
    fleet.act_on(&b, "y/write?1").await;
    if both_leave {
        let left = tokio::join!(
            fleet.leave(&a, "POST", "?nodes=all"),
            fleet.leave(&b, "POST", "?nodes=all"),
        );
        assert_eq!(left.1 .1["state"], "left", "{left:?}");
        assert_eq!(left.0 .1["state"], "left", "{left:?}");
    } else {
        fleet.s3.take_calls();
        let begun = Instant::now();
        let left = fleet.leave(&a, "POST", "?nodes=one").await.1;
        let took = begun.elapsed();
        let mut calls = std::collections::BTreeMap::new();
        for call in fleet.s3.take_calls() {
            *calls.entry(call.op).or_insert(0) += 1;
        }
        eprintln!("a pair, one leaves: {took:?}, the requests of both nodes: {calls:?}");
        assert_eq!(left["state"], "left", "{left}");
    }
    for name in ["a", "b"] {
        let log = fleet.log_of(name).await;
        assert_eq!(
            (&log["state"], &log["active"]),
            (&json!("open"), &json!(false))
        );
    }
    signal(&a, "-KILL");
    signal(&b, "-KILL");
    drop((a, b));
    for name in ["a", "b"] {
        std::fs::remove_dir_all(fleet.root.path().join(name)).unwrap();
    }
    let killed = Instant::now();
    let next = fleet.node_with("c", &[("CELLD_TTL_MS", "5000")]).await;
    let within = TTL + Duration::from_secs(3);
    fleet.rows_until(&next, "x/read", "1", within).await;
    fleet.rows_until(&next, "y/read", "1", within).await;
    eprintln!("the next node had both after {:?}", killed.elapsed());
    // One node comes back under its name without its disk: it recovers its own log
    // before it serves. The sweep of the other node closes the second log.
    let begun = Instant::now();
    let again = fleet.node_with("a", &[("CELLD_TTL_MS", "5000")]).await;
    fleet.rows_until(&again, "x/read", "1", within).await;
    eprintln!("the first node was back after {:?}", begun.elapsed());
    assert!(begun.elapsed() < within, "{:?}", begun.elapsed());
    loop {
        let log = fleet.log_of("b").await;
        if log.is_null() || log["state"] == "sealed" {
            break;
        }
        // The sweep comes every 30 seconds.
        assert!(killed.elapsed() < TTL + Duration::from_secs(40), "{log}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("the second log was closed after {:?}", killed.elapsed());
    assert_eq!(fleet.losses(), [""; 0]);
}

/// One node of a pair is killed with writes that only the disks have. The other one says
/// so, and a command says the same, until the log is in the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_node_and_a_command_answer_for_a_silent_one() {
    let fleet = Fleet::leaver().await;
    let [a, b] = fleet.pair(&[("CELLD_TTL_MS", "5000")]).await;
    let command = async |node: &str| -> Value {
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command.env_clear().envs(fleet.s3.env()).kill_on_drop(true);
        let said = command.args(["node", "disk", node, "--bucket", s3::BUCKET]);
        let said = said.output().await.unwrap();
        let error = String::from_utf8_lossy(&said.stderr);
        assert!(said.status.success(), "{error}");
        serde_json::from_slice(&said.stdout).unwrap()
    };
    let asks = async |node: &str| {
        let (status, body) = fleet.leave(&b, "GET", &format!("?node={node}")).await;
        assert_eq!(status, 200, "{body}");
        body
    };
    fleet.s3.misbehave(|call| match writes(call) {
        true if call.key.contains("cells/") || call.key.contains("/bundle/") => Fault::Refuse,
        _ => Fault::None,
    });
    let rows = fleet.act_on(&a, "warm0/write?2").await;
    signal(&a, "-KILL");
    let said = asks("a").await;
    assert_eq!(
        (&said["needed"], &said["known"]),
        (&json!(true), &json!(true))
    );
    let by = said["needed_by"].as_array().unwrap();
    assert!(
        by.iter().any(|by| by.as_str().unwrap().starts_with("a/")),
        "{said}"
    );
    let same = command("a").await;
    assert_eq!(
        (&same["needed"], &same["needed_by"]),
        (&said["needed"], &said["needed_by"])
    );
    assert_eq!(asks("nobody").await["known"], false);
    assert_eq!(fleet.leave(&b, "GET", "?name=a").await.0, 400);

    fleet.s3.behave();
    let begun = Instant::now();
    while asks("a").await["needed"] == true {
        assert!(begun.elapsed() < Duration::from_secs(60));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(command("a").await["needed"], false);
    let within = Duration::from_secs(20);
    fleet.rows_until(&b, "warm0/read", &rows, within).await;
    assert_eq!(fleet.losses(), [""; 0]);
}

/// A socket to an object, held by a client that never closes it.
async fn socket(node: &Node, path: &str) -> tokio::net::TcpStream {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let address = node.public.trim_start_matches("http://");
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let hello = format!(
        "GET /{path} HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\n\
         Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream.write_all(hello.as_bytes()).await.unwrap();
    let mut status = [0; 12];
    stream.read_exact(&mut status).await.unwrap();
    assert_eq!(&status, b"HTTP/1.1 101");
    stream
}

/// The other node takes the cells one by one while the application writes through it. No
/// write is refused, and none is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_leaves_while_the_application_writes() {
    let fleet = std::sync::Arc::new(Fleet::leaver().await);
    let [a, b] = fleet.pair(&[]).await;
    const OBJECTS: usize = 5;
    for n in 0..OBJECTS {
        fleet.act_on(&a, &format!("busy{n}/write?0")).await;
    }
    let b = std::sync::Arc::new(b);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = tokio::spawn({
        let (fleet, b, stop) = (fleet.clone(), b.clone(), stop.clone());
        async move {
            let (mut written, mut slowest) = (0, Duration::ZERO);
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                let begun = Instant::now();
                let path = format!("busy{}/write?1", written % OBJECTS);
                fleet.act_on(&b, &path).await;
                slowest = slowest.max(begun.elapsed());
                written += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (written, slowest)
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let left = fleet.leave(&a, "POST", "?nodes=one").await.1;
    assert_eq!(left["state"], "left", "{left}");
    signal(&a, "-KILL");
    drop(a);
    std::fs::remove_dir_all(fleet.root.path().join("a")).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let (written, slowest) = writer.await.unwrap();
    eprintln!("{written} writes, the slowest took {slowest:?}");
    let mut rows = 0;
    for n in 0..OBJECTS {
        let count = fleet.act_on(&b, &format!("busy{n}/read")).await;
        rows += count.parse::<usize>().unwrap();
    }
    assert_eq!(rows, OBJECTS + written);
    assert_eq!(fleet.losses(), [""; 0]);
}

/// Each node of a pair is replaced by one with an empty disk, while a socket that nobody
/// closes keeps an object at work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pair_with_an_open_socket_is_replaced_whole() {
    let fleet = Fleet::leaver().await;
    let [mut a, mut b] = fleet.pair(&[]).await;
    let warm = fleet.act_on(&a, "warm0/read").await;
    for turn in 1..=2 {
        let _socket = socket(&a, "talks/socket").await;
        fleet.act_on(&a, "talks/write?1").await;
        let left = fleet.leave(&a, "POST", "?nodes=one&within_ms=8000").await.1;
        assert_eq!(left["state"], "left", "{turn}: {left}");
        signal(&a, "-TERM");
        ends(a, Duration::from_secs(20)).await;
        let name = ["a", "b"][turn - 1];
        std::fs::remove_dir_all(fleet.root.path().join(name)).unwrap();
        let new = fleet.node_with(["c", "d"][turn - 1], &[]).await;
        let within = Duration::from_secs(20);
        let rows = turn.to_string();
        fleet.rows_until(&new, "talks/read", &rows, within).await;
        (a, b) = (b, new);
    }
    fleet
        .rows_until(&b, "warm0/read", &warm, Duration::from_secs(20))
        .await;
    drop(a);
    assert_eq!(fleet.losses(), [""; 0]);
}

/// Both nodes go, and a new one starts in the middle of it. It writes at once, and has all
/// that the two have acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_joins_a_pair_that_goes_writes_at_once() {
    let fleet = Fleet::leaver().await;
    let [a, b] = fleet.pair(&[]).await;
    fleet.act_on(&a, "x/write?1").await;
    fleet.act_on(&b, "y/write?1").await;
    let begun = Instant::now();
    let (left_a, left_b, new) = tokio::join!(
        fleet.leave(&a, "POST", "?nodes=all"),
        fleet.leave(&b, "POST", "?nodes=all"),
        async {
            let new = fleet.node_with("c", &[]).await;
            for path in ["x/write?2", "y/write?2"] {
                fleet
                    .rows_until(&new, path, "2", Duration::from_secs(15))
                    .await;
            }
            eprintln!("the new node wrote after {:?}", begun.elapsed());
            new
        },
    );
    assert_eq!(left_a.1["state"], "left", "{left_a:?}");
    assert_eq!(left_b.1["state"], "left", "{left_b:?}");
    signal(&a, "-KILL");
    signal(&b, "-KILL");
    drop((a, b));
    for name in ["a", "b"] {
        std::fs::remove_dir_all(fleet.root.path().join(name)).unwrap();
    }
    for path in ["x/read", "y/read"] {
        fleet
            .rows_until(&new, path, "2", Duration::from_secs(20))
            .await;
    }
    assert_eq!(fleet.losses(), [""; 0]);
}

/// More cells than a node lets go at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_with_many_cells_leaves_with_all_of_them() {
    const CELLS: usize = 200;
    let fleet = Fleet::leaver().await;
    let node = fleet.node("a").await;
    for n in 0..CELLS {
        assert_eq!(fleet.act_on(&node, &format!("m{n}/write?1")).await, "1");
    }
    let begun = Instant::now();
    let left = fleet.leave(&node, "POST", "?nodes=all").await.1;
    assert_eq!(left["state"], "left", "{left}");
    eprintln!("{CELLS} cells left in {:?}", begun.elapsed());
    signal(&node, "-KILL");
    drop(node);
    std::fs::remove_dir_all(fleet.root.path().join("a")).unwrap();
    let next = fleet.node("b").await;
    for n in 0..CELLS {
        let path = format!("m{n}/read");
        fleet
            .rows_until(&next, &path, "1", Duration::from_secs(20))
            .await;
    }
}

/// The leader is gone with its disk right after a write, and the node with the only copy is
/// told to stop in the same moment. It puts the rows into the bucket before it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_right_after_the_partner_died_keeps_its_rows() {
    let env = [("CELLD_TTL_MS", "5000"), ("CELLD_LOG_FLUSH_MS", "600000")];
    let fleet = Fleet::leaver().await;
    let [a, b] = fleet.pair(&env).await;
    let rows: Vec<String> = (2..6).map(|n| format!("warm0/write?{n}")).collect();
    let mut last = String::new();
    for path in &rows {
        last = fleet.act_on(&a, path).await;
    }
    signal(&a, "-KILL");
    signal(&b, "-TERM");
    drop(a);
    let took = ends(b, Duration::from_secs(60)).await;
    eprintln!("it stopped after {took:?}");
    for name in ["a", "b"] {
        std::fs::remove_dir_all(fleet.root.path().join(name)).unwrap();
    }
    let next = fleet.node_with("c", &env).await;
    fleet
        .rows_until(&next, "warm0/read", &last, Duration::from_secs(30))
        .await;
    assert_eq!(fleet.losses(), [""; 0]);
}
