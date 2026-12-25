// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! What the sockets of a node may hold of its memory. A client that does not
//! read, or one that sends a message without an end, loses its own connection
//! and takes no other client, and no application, with it.
//!
//! The nodes run as in a pod of 256 MiB: `CELLD_MAX_RSS_MB` is 80 percent of it,
//! which leaves 51 MiB to all the sockets together.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode, Payload};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

const MIB: usize = 1 << 20;
/// 80 percent of 256 MiB.
const POD: usize = 205;

const CONFIG: &str = r#"{
  "name":"memory", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// A Worker, an object with a regular socket and one with a hibernatable
/// socket do the same: `flood N SIZE` sends N messages to the client, `all N
/// SIZE` to every client, with a pause of a third number of milliseconds, and any other message gets its length back.
const WORKER: &str = r#"
const answer = async (message, one, all) => {
  const [word, count, size, pause] = typeof message === "string" ? message.split(" ") : [];
  if (word !== "flood" && word !== "all") return one(String(message.length ?? message.byteLength));
  // One buffer, so that the garbage of the application is not in the way.
  const data = new Uint8Array(Number(size));
  for (let i = 0; i < Number(count); i++) {
    data[0] = i;
    (word === "all" ? all : one)(data);
    // A turn for each message, as an application that streams has.
    await new Promise((resolve) => setTimeout(resolve, Number(pause ?? 0)));
  }
};
const text = (event) => [event.code, event.reason, event.wasClean].join();
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const room = env.ROOM.getByName(url.searchParams.get("n"));
    if (url.pathname !== "/worker") return room.fetch(request);
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    const one = (data) => server.send(data);
    server.addEventListener("message", (event) => {
      ctx.waitUntil(answer(event.data, one).catch(() => {}));
    });
    ctx.waitUntil(new Promise((resolve) => server.addEventListener("close", (event) =>
      resolve(room.fetch("http://room/tell", { method: "POST", body: text(event) })))));
    return new Response(null, { status: 101, webSocket: client });
  },
};
export class Room {
  constructor(state) {
    this.state = state;
    this.regular = new Set();
    this.id = crypto.randomUUID();
    state.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "p".repeat(2000)));
  }
  async tell(text) {
    await this.state.storage.put("told", [...await this.told(), text]);
  }
  async told() { return (await this.state.storage.get("told")) ?? []; }
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/tell") { await this.tell(await request.text()); return new Response(); }
    if (pathname === "/id") return new Response(this.id);
    if (pathname === "/told") return Response.json(await this.told());
    const [client, server] = Object.values(new WebSocketPair());
    if (pathname === "/regular") {
      server.accept();
      this.regular.add(server);
      const all = (data) => { for (const socket of this.regular) try { socket.send(data); } catch {} };
      server.addEventListener("message", (event) =>
        answer(event.data, (data) => server.send(data), all).catch(() => {}));
      server.addEventListener("close", (event) => { this.regular.delete(server); this.tell(text(event)); });
    } else {
      this.state.acceptWebSocket(server);
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, message) {
    const all = (data) => { for (const socket of this.state.getWebSockets()) try { socket.send(data); } catch {} };
    return answer(message, (data) => ws.send(data), all);
  }
  webSocketClose(ws, code, reason, wasClean) { return this.tell(text({ code, reason, wasClean })); }
}
"#;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { timeout(Duration::from_secs(120), test).await })
        .expect("the test timed out");
}

struct Node {
    child: Mutex<Child>,
    address: String,
    log: Arc<Mutex<String>>,
}

impl Node {
    async fn start(root: &Path, name: &str, ceiling_mb: usize) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_MAX_RSS_MB", ceiling_mb.to_string())
            .env("CELLD_IDLE_EVICT_S", "1")
            .env("RUST_LOG", "warn")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        let mut errors = BufReader::new(child.stderr.take().unwrap()).lines();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let kept = log.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = errors.next_line().await {
                kept.lock().unwrap().push_str(&format!("{line}\n"));
            }
        });
        let address = loop {
            let line = lines.next_line().await.unwrap().expect("the node exited");
            if let Some(address) = line.strip_prefix("celld listening on ") {
                break address.split_whitespace().next().unwrap().to_owned();
            }
        };
        let kept = log.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                kept.lock().unwrap().push_str(&format!("{line}\n"));
            }
        });
        Self {
            child: Mutex::new(child),
            address,
            log,
        }
    }

    async fn open(&self, path: &str) -> ws_client::Connection {
        ws_client::connect(&format!("ws://{}/{path}", self.address), Default::default())
            .await
            .unwrap_or_else(|error| panic!("{path}: {error}"))
    }

    async fn get(&self, path: &str) -> String {
        let url = format!("http://{}/{path}", self.address);
        reqwest::get(url).await.unwrap().text().await.unwrap()
    }

    /// The closes that the object `name` heard, once one has `code`.
    async fn told(&self, name: &str, code: u16) -> Vec<String> {
        let mut told = Vec::new();
        for _ in 0..200 {
            // A node without memory answers with something else.
            let reply = self.get(&format!("told?n={name}")).await;
            told = serde_json::from_str(&reply).unwrap_or_default();
            if told
                .iter()
                .any(|line: &String| line.starts_with(&code.to_string()))
            {
                return told;
            }
            sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "{name}: no {code} in {told:?}\n{}",
            self.log.lock().unwrap()
        );
    }

    /// Whether the node still runs, and what it said last. A client that is cut
    /// without a close can be the fault of the socket or the end of the node.
    fn state(&self) -> String {
        let exit = self.child.lock().unwrap().try_wait().unwrap();
        let log = self.log.lock().unwrap();
        let last: Vec<_> = log.lines().rev().take(15).collect();
        format!("the node: {exit:?}, its log from the end: {last:#?}")
    }

    /// The log lines about a limit.
    fn limits(&self) -> Vec<String> {
        let log = self.log.lock().unwrap();
        let limit = |line: &&str| line.contains("closed a WebSocket at a memory limit");
        log.lines().filter(limit).map(str::to_owned).collect()
    }

    async fn rss_mib(&self) -> usize {
        let pid = self.child.lock().unwrap().id().unwrap().to_string();
        let mut ps = Command::new("ps");
        let output = ps.args(["-o", "rss=", "-p", &pid]).output().await.unwrap();
        let kib = String::from_utf8(output.stdout).unwrap();
        kib.trim().parse::<usize>().unwrap() / 1024
    }

    /// Run `work` and give the most memory that the node had meanwhile. The work does not
    /// wait for a measurement: a client that reads nothing for a third of a second is so
    /// far behind that the node closes its socket.
    async fn peak<T>(&self, work: impl std::future::Future<Output = T>) -> (T, usize) {
        let peak = std::cell::Cell::new(self.rss_mib().await);
        let measure = async {
            loop {
                sleep(Duration::from_millis(50)).await;
                peak.set(peak.get().max(self.rss_mib().await));
            }
        };
        let done = celld::asyncrt::select! {
            done = work => done,
            () = measure => unreachable!("the measurement has no end"),
        };
        (done, peak.get().max(self.rss_mib().await))
    }
}

async fn deploy(root: &Path) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
    let built = deploy::build(&deploy::Options {
        config: Some(root.to_owned()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: deploy::VarOverrides::None,
        local_images: true,
        no_activate: false,
    })
    .unwrap();
    celld::wake_format::ensure_ready(&bucket).await.unwrap();
    deploy::write(&bucket, &built).await.unwrap();
}

async fn say(connection: &mut ws_client::Connection, text: &str) {
    let frame = Frame::text(Payload::Borrowed(text.as_bytes()));
    connection.socket.write_frame(frame).await.unwrap();
}

/// The next message, or the code of the close.
async fn hear(connection: &mut ws_client::Connection) -> Result<Vec<u8>, u16> {
    connection.socket.set_auto_close(false);
    match connection.socket.read_frame().await {
        Ok(frame) if frame.opcode == OpCode::Close => {
            Err(u16::from_be_bytes([frame.payload[0], frame.payload[1]]))
        }
        Ok(frame) => Ok(frame.payload.to_vec()),
        Err(_) => Err(1006),
    }
}

/// Send one message of `size` bytes in frames of `part` bytes. The node can
/// hang up in the middle.
async fn upload(connection: &mut ws_client::Connection, size: usize, part: usize, end: bool) {
    let bytes = vec![b'a'; part];
    for start in (0..size).step_by(part) {
        let last = start + part >= size;
        let opcode = if start == 0 {
            OpCode::Text
        } else {
            OpCode::Continuation
        };
        let payload = Payload::Borrowed(&bytes[..part.min(size - start)]);
        let frame = Frame::new(last && end, opcode, None, payload);
        if connection.socket.write_frame(frame).await.is_err() {
            return;
        }
    }
}

/// The client stops reading, and the application sends 300 MiB. That is one
/// more than the limit of a pod.
#[test]
fn a_client_that_does_not_read_loses_only_its_own_socket() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let owner = Node::start(root.path(), "owner", POD).await;
        let mut failures = Vec::new();
        let mut check = |what: &str, peak: usize, closes: &[String]| {
            eprintln!("{what}: {peak} MiB, {closes:?}");
            if peak > 200 {
                failures.push(format!("{what}: {peak} MiB"));
            }
        };
        // The same for a client that reads, to compare.
        // The pause lets it keep up on a machine that is busy.
        let mut healthy = owner.open("hibernatable?n=healthy").await;
        let ((), peak) = owner
            .peak(async {
                say(&mut healthy, &format!("flood 300 {MIB} 10")).await;
                for _ in 0..300 {
                    if let Err(code) = hear(&mut healthy).await {
                        panic!("closed with {code}; {}", owner.state());
                    }
                }
            })
            .await;
        check("a client that reads", peak, &[]);
        for kind in ["worker", "regular", "hibernatable"] {
            let mut slow = owner.open(&format!("{kind}?n={kind}")).await;
            let (told, peak) = owner
                .peak(async {
                    say(&mut slow, &format!("flood 300 {MIB}")).await;
                    timeout(Duration::from_secs(20), owner.told(kind, 1011)).await
                })
                .await;
            check(kind, peak, &told.unwrap_or_default());
        }

        // The object is out of memory, and the host answers for it.
        let mut slow = owner.open("hibernatable?n=answers").await;
        let first = owner.get("id?n=answers").await;
        sleep(Duration::from_secs(4)).await;
        let (told, peak) = owner
            .peak(async {
                for _ in 0..40_000 {
                    if timeout(Duration::from_secs(1), say(&mut slow, "ping"))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                timeout(Duration::from_secs(5), owner.told("answers", 1011)).await
            })
            .await;
        check("hibernated", peak, &told.unwrap_or_default());
        assert_ne!(
            owner.get("id?n=answers").await,
            first,
            "it did not hibernate"
        );

        // The object is on the first node, the client on the second.
        assert_eq!(owner.get("told?n=remote").await, "[]");
        let peer = Node::start(root.path(), "peer", POD).await;
        let mut slow = peer.open("hibernatable?n=remote").await;
        let ((told, at_owner), at_peer) = peer
            .peak(owner.peak(async {
                say(&mut slow, &format!("flood 300 {MIB}")).await;
                timeout(Duration::from_secs(20), owner.told("remote", 1011)).await
            }))
            .await;
        check("remote, owner", at_owner, &told.unwrap_or_default());
        check("remote, peer", at_peer, &[]);
        assert!(failures.is_empty(), "{failures:?}");
        assert_eq!(owner.limits().len(), 5, "{:#?}", owner.limits());
    });
}

/// One client is slow, and the object sends the same to all.
#[test]
fn a_broadcast_reaches_the_others() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", POD).await;
        for kind in ["regular", "hibernatable"] {
            let path = format!("{kind}?n={kind}");
            let _slow = node.open(&path).await;
            let mut healthy = Vec::new();
            for _ in 0..4 {
                let mut connection = node.open(&path).await;
                healthy.push(tokio::spawn(async move {
                    let mut heard = Vec::new();
                    for _ in 0..100 {
                        heard.push(
                            hear(&mut connection).await.unwrap_or_else(|code| {
                                panic!("a healthy client was closed with {code}")
                            })[0],
                        );
                    }
                    heard
                }));
            }
            let mut sender = node.open(&path).await;
            say(&mut sender, &format!("all 100 {MIB} 20")).await;
            while match hear(&mut sender).await {
                Ok(data) => data[0] != 99,
                Err(code) => panic!("closed with {code}; {}", node.state()),
            } {}
            for heard in healthy {
                assert_eq!(heard.await.unwrap(), (0..100).collect::<Vec<u8>>());
            }
            node.told(kind, 1011).await;
        }
    });
}

/// The client reads all the time, and is slower than the application. It falls
/// behind until the limit, and hears why it is closed.
#[test]
fn a_client_that_is_too_slow_hears_the_code() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", POD).await;
        let mut slow = node.open("hibernatable?n=slow").await;
        say(&mut slow, &format!("flood 300 {MIB}")).await;
        let mut heard = 0;
        let code = loop {
            match hear(&mut slow).await {
                Ok(data) => assert_eq!(data[0], heard),
                Err(code) => break code,
            }
            heard += 1;
            sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(code, 1011, "after {heard}; {}", node.state());
    });
}

/// A healthy client is late for a while, or its network is slow.
#[test]
fn a_client_that_catches_up_keeps_its_socket() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", POD).await;
        // A burst of 25 MiB: nothing for five seconds, then all of it.
        let mut late = node.open("hibernatable?n=late").await;
        say(&mut late, &format!("flood 25 {MIB}")).await;
        // The same to a client that takes 1.5 MiB each second.
        let mut slow = node.open("worker?n=slow").await;
        say(&mut slow, &format!("flood 18 {MIB}")).await;
        sleep(Duration::from_secs(5)).await;
        let slow = async {
            for i in 0..18 {
                assert_eq!(hear(&mut slow).await.map(|data| data[0]), Ok(i));
                sleep(Duration::from_millis(650)).await;
            }
            say(&mut slow, "still here").await;
            assert_eq!(hear(&mut slow).await, Ok(b"10".to_vec()));
        };
        let late = async {
            for i in 0..25 {
                assert_eq!(hear(&mut late).await.map(|data| data[0]), Ok(i));
            }
            say(&mut late, "still here").await;
            assert_eq!(hear(&mut late).await, Ok(b"10".to_vec()));
        };
        tokio::join!(slow, late);
        assert!(node.limits().is_empty(), "{:?}", node.limits());
    });
}

#[test]
fn a_message_has_at_most_32_mib() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", 1024).await;
        let limit = 32 * MIB;
        for kind in ["worker", "hibernatable"] {
            let path = format!("{kind}?n={kind}");
            // In one frame and in many, exactly the limit arrives.
            for part in [limit, MIB, 10_000] {
                let mut connection = node.open(&path).await;
                upload(&mut connection, limit, part, true).await;
                let heard = hear(&mut connection).await;
                assert_eq!(heard, Ok(limit.to_string().into_bytes()), "{kind} {part}");
            }
            // One byte more does not, and a message without an end neither.
            for (size, part, end) in [(limit + 1, limit + 1, true), (300 * MIB, MIB, false)] {
                let mut connection = node.open(&path).await;
                let before = node.rss_mib().await;
                let (heard, peak) = node
                    .peak(async {
                        let sent = timeout(
                            Duration::from_secs(5),
                            upload(&mut connection, size, part, end),
                        );
                        let _ = sent.await;
                        timeout(Duration::from_secs(5), hear(&mut connection)).await
                    })
                    .await;
                eprintln!("{kind} {size} in {part}: {heard:?}, {before} to {peak} MiB");
                assert!(!matches!(heard, Ok(Ok(_)) | Err(_)), "{kind} {size}");
                assert!(peak < before + 64, "{kind} {size}: {before} to {peak} MiB");
            }
            node.told(kind, 1009).await;
        }
        // The close reaches a client that stops just after the limit.
        let mut connection = node.open("hibernatable?n=over").await;
        upload(&mut connection, limit + MIB, MIB, false).await;
        assert_eq!(hear(&mut connection).await, Err(1009));
    });
}

/// Each of these sockets is within its own limit. Together the twenty would hold 400 MiB.
#[test]
fn many_sockets_together_stay_within_the_node() {
    // The pod has 256 MiB. The node takes about 200 of them here, and up to 212.
    const MOST: usize = 240;
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", POD).await;
        let mut healthy = node.open("hibernatable?n=healthy").await;
        let mut failures = Vec::new();

        // Twenty clients do not read, 20 MiB for each.
        let mut slow = Vec::new();
        let ((), peak) = node
            .peak(async {
                for i in 0..20 {
                    let mut connection = node.open(&format!("hibernatable?n=slow{i}")).await;
                    say(&mut connection, &format!("flood 20 {MIB}")).await;
                    slow.push(connection);
                }
                sleep(Duration::from_secs(4)).await;
            })
            .await;
        eprintln!(
            "20 slow clients: {peak} MiB, {} closed",
            node.limits().len()
        );
        if peak > MOST {
            failures.push(format!("slow clients: {peak} MiB"));
        }
        drop(slow);

        // Twenty clients begin a message of 20 MiB and do not end it.
        sleep(Duration::from_secs(1)).await;
        let mut begun = Vec::new();
        let ((), peak) = node
            .peak(async {
                for i in 0..20 {
                    let mut connection = node.open(&format!("hibernatable?n=begun{i}")).await;
                    let sent = upload(&mut connection, 20 * MIB, MIB, false);
                    let _ = timeout(Duration::from_secs(2), sent).await;
                    begun.push(connection);
                }
            })
            .await;
        eprintln!(
            "20 begun messages: {peak} MiB, {} closed",
            node.limits().len()
        );
        if peak > MOST {
            failures.push(format!("begun messages: {peak} MiB"));
        }
        drop(begun);

        // Twenty clients sent a large message and stay: it is gone.
        sleep(Duration::from_secs(1)).await;
        let mut idle = Vec::new();
        for i in 0..20 {
            let mut connection = node.open(&format!("hibernatable?n=idle{i}")).await;
            let size = 10 * MIB;
            upload(&mut connection, size, size, true).await;
            let heard = hear(&mut connection).await;
            assert_eq!(heard, Ok(size.to_string().into_bytes()), "{i}");
            idle.push(connection);
        }
        sleep(Duration::from_secs(2)).await;
        let rss = node.rss_mib().await;
        eprintln!("20 idle clients after a large message: {rss} MiB");
        if rss > MOST {
            failures.push(format!("idle clients: {rss} MiB"));
        }

        say(&mut healthy, "still here").await;
        assert_eq!(hear(&mut healthy).await, Ok(b"10".to_vec()));
        assert!(failures.is_empty(), "{failures:?}");
    });
}

/// A client that says a length and sends nothing costs nothing.
#[test]
fn a_length_alone_holds_no_memory() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let node = Node::start(root.path(), "node", POD).await;
        let mut said = Vec::new();
        for i in 0..20 {
            let mut socket = tokio::net::TcpStream::connect(&node.address).await.unwrap();
            let request = format!(
                "GET /hibernatable?n=said{i} HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\n\
                 Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                 Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
            );
            socket.write_all(request.as_bytes()).await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(socket.read_u8().await.unwrap());
            }
            assert!(head.starts_with(b"HTTP/1.1 101"));
            // A binary frame of 32 MiB, masked, and three bytes of it.
            let mut frame = vec![0x82, 0xff];
            frame.extend((32 * MIB as u64).to_be_bytes());
            frame.extend([0; 7]);
            socket.write_all(&frame).await.unwrap();
            said.push(socket);
        }
        sleep(Duration::from_secs(1)).await;
        assert!(node.limits().is_empty(), "{:?}", node.limits());
        let mut healthy = node.open("hibernatable?n=healthy").await;
        upload(&mut healthy, 20 * MIB, MIB, true).await;
        let all = (20 * MIB).to_string().into_bytes();
        assert_eq!(hear(&mut healthy).await, Ok(all));
    });
}
