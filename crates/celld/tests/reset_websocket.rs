// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A write that the bucket never gets resets its object, and the sockets of the
//! object end with it.
//!
//! A regular socket that stayed open kept the discarded instance alive. It
//! answered from the memory of the lost write, beside the new instance, and a
//! client that only listens never learned of the reset.

use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use celld::{deploy, ws_client};
use fastwebsockets::{Frame, OpCode};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::runtime::Runtime;

const CONFIG: &str = r#"{
  "name":"reset", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
export default {
  fetch(request, env) {
    return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request);
  },
};

export class Room {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/put") {
      await this.state.storage.put("value", "new");
      return new Response("stored");
    }
    const after = Number(new URL(request.url).searchParams.get("after"));
    if (after) await new Promise((done) => setTimeout(done, after));
    const [client, server] = Object.values(new WebSocketPair());
    if (pathname === "/hibernatable") {
      this.state.acceptWebSocket(server);
    } else {
      server.accept();
      server.addEventListener("message", (event) => server.send(event.data));
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, message) { ws.send(message); }
}
"#;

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

/// Change the local bucket, whose objects are the rows of one table.
fn execute(root: &Path, sql: &str) {
    let db = rusqlite::Connection::open(root.join("objects.sqlite3")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    db.execute_batch(sql).unwrap();
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut log = log.lock().unwrap();
            log.push_str(&line);
            log.push('\n');
        }
    });
}

async fn status(url: &str) -> Option<u16> {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let response = client.get(url).send().await.ok()?;
    Some(response.status().as_u16())
}

/// Send a message and return what comes back.
async fn say(client: &mut ws_client::Connection, text: &str) -> String {
    let frame = Frame::text(text.as_bytes().to_vec().into());
    if client.socket.write_frame(frame).await.is_err() {
        return "broken".into();
    }
    hear(client).await
}

/// Wait for a message or a close, or for "nothing" when the socket stays open
/// and silent.
async fn hear(client: &mut ws_client::Connection) -> String {
    let answer = tokio::time::timeout(Duration::from_secs(5), client.socket.read_frame()).await;
    match answer {
        Err(_) => "nothing".into(),
        Ok(Err(_)) => "broken".into(),
        Ok(Ok(frame)) if frame.opcode == OpCode::Close => {
            let code = frame
                .payload
                .get(..2)
                .map_or(1005, |code| u16::from_be_bytes([code[0], code[1]]));
            format!("closed {code}")
        }
        Ok(Ok(frame)) => String::from_utf8_lossy(&frame.payload).into_owned(),
    }
}

/// The process takes one host runtime, so the tests share it.
static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    let runtime = Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

/// A node on the bucket of `root`, its address and its log.
async fn start(root: &Path) -> (Child, String, Arc<Mutex<String>>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_NODE", "node")
        .env("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "2")
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let log = Arc::new(Mutex::new(String::new()));
    capture(child.stdout.take().unwrap(), log.clone());
    capture(child.stderr.take().unwrap(), log.clone());
    let address = loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let log = log.lock().unwrap();
        let line = (log.lines()).find_map(|line| line.strip_prefix("celld listening on "));
        if let Some(line) = line {
            break line.split_whitespace().next().unwrap().to_owned();
        }
        assert!(child.try_wait().unwrap().is_none(), "{log}");
    };
    while status(&format!("http://{address}/.well-known/celld/health")).await != Some(200) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (child, address, log)
}

#[test]
fn a_reset_ends_the_sockets_of_its_object() {
    let test = async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        deploy(root).await;
        let (_child, address, log) = start(root).await;

        let mut clients = Vec::new();
        for kind in ["regular", "hibernatable"] {
            let url = format!("ws://{address}/{kind}");
            let mut client = ws_client::connect(&url, Default::default())
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            assert_eq!(say(&mut client, "before").await, "before");
            clients.push((kind, client));
        }

        execute(
            root,
            "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx%'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
        );
        // An ordinary request, and not a message of these sockets, makes the
        // write that cannot be proved.
        let refused = status(&format!("http://{address}/put")).await;
        assert!(refused.is_some_and(|status| status >= 500), "{refused:?}");
        execute(root, "DROP TRIGGER refuse");

        let mut seen = Vec::new();
        for (kind, client) in &mut clients {
            // Many clients only listen.
            seen.push((*kind, hear(client).await));
        }
        let closed = "closed 1011".to_string();
        assert_eq!(
            seen,
            [("regular", closed.clone()), ("hibernatable", closed)],
            "{}",
            log.lock().unwrap()
        );
    };
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(90), test).await })
        .expect("the reset test timed out");
}

/// Sockets that open at every moment around a reset. The actor can read that one has
/// opened when it has reset the object already. Each client hears an end, or its socket
/// is one of the next instance and works; none is left on a socket that is silent.
#[test]
fn a_socket_that_opens_beside_a_reset_is_not_left_silent() {
    let test = async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        deploy(root).await;
        let (mut child, address, log) = start(root).await;
        // The object is in memory before the bucket refuses its files.
        let mut first =
            ws_client::connect(&format!("ws://{address}/hibernatable"), Default::default())
                .await
                .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(say(&mut first, "before").await, "before");
        execute(
            root,
            "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx%'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
        );
        let put = format!("http://{address}/put");
        let over = AtomicBool::new(false);
        let reset = async {
            let refused = status(&put).await;
            assert!(refused.is_some_and(|status| status >= 500), "{refused:?}");
            tokio::time::sleep(Duration::from_millis(300)).await;
            over.store(true, Ordering::Relaxed);
        };
        let sockets = async {
            let mut sockets = Vec::new();
            while !over.load(Ordering::Relaxed) {
                let kind = ["regular", "hibernatable"][sockets.len() % 2];
                let url = format!("ws://{address}/{kind}?after=50");
                sockets.push(tokio::spawn(async move {
                    let opened = ws_client::connect(&url, Default::default());
                    match tokio::time::timeout(Duration::from_secs(20), opened).await {
                        Err(_) => "no answer".to_string(),
                        Ok(Err(_)) => "refused".into(),
                        Ok(Ok(mut client)) => {
                            let mut heard = say(&mut client, "hello").await;
                            // The gate can hold an answer until the reset.
                            for _ in 0..3 {
                                if heard == "nothing" {
                                    heard = hear(&mut client).await;
                                }
                            }
                            heard
                        }
                    }
                }));
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            futures_util::future::join_all(sockets).await
        };
        let ((), seen) = tokio::join!(reset, sockets);
        let seen: Vec<String> = seen.into_iter().map(Result::unwrap).collect();
        execute(root, "DROP TRIGGER refuse");
        let mut kinds = std::collections::BTreeMap::new();
        for one in &seen {
            *kinds.entry(one.as_str()).or_insert(0) += 1;
        }
        eprintln!("{kinds:?}");
        let log = log.lock().unwrap();
        assert!(!log.contains("panicked"), "{log}");
        assert!(child.try_wait().unwrap().is_none(), "the node ended: {log}");
        for silent in ["nothing", "no answer"] {
            assert!(!kinds.contains_key(silent), "{kinds:?}");
        }
    };
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(90), test).await })
        .expect("the test timed out");
}
