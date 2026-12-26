// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A foreign server says how long its answer is, and can say anything. The node makes no
//! room for a length, only for bytes.

mod support;

use support::Dev;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const CONFIG: &str = r#"{
  "name":"announced", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"
const wait = (ms) => new Promise((done) => setTimeout(done, ms, "waits"));
export default {
  async fetch(request) {
    const { searchParams: ask } = new URL(request.url);
    if (!ask.has("server")) return new Response("ok");
    const one = async () => {
      const answer = await fetch(`http://${ask.get("server")}/${ask.get("path")}`);
      const read = answer[ask.get("how")]();
      return Promise.race([read.then((body) => String(body.byteLength ?? body.size ?? body.length)), wait(2_000)]);
    };
    const said = Array.from({ length: Number(ask.get("times")) }, () =>
      one().catch((error) => "error: " + (error.name ?? error)));
    return Response.json([...new Set(await Promise.all(said))]);
  },
};
"#;

/// `/<length>/<bytes to send>/<end or still>`
async fn server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut head = [0; 4096];
                let read = client.read(&mut head).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&head[..read]).into_owned();
                let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                let [_, length, bytes, then] = path.split('/').collect::<Vec<_>>()[..] else {
                    return;
                };
                let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\n");
                let _ = client.write_all(head.as_bytes()).await;
                let body = vec![b'x'; bytes.parse().unwrap()];
                let _ = client.write_all(&body).await;
                if then == "still" {
                    tokio::time::sleep(std::time::Duration::from_secs(20)).await;
                }
            });
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_length_that_nobody_sends_takes_no_memory() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let server = server().await;
    let ask = async |path: &str, how: &str, times: usize| {
        let path = format!("/?server={server}&path={path}&how={how}&times={times}");
        let (status, body) = dev.get(&path).await;
        assert_eq!(status, 200, "{path}: {body}\n{}", dev.log());
        body
    };
    // As long as it says, and the last one says less than it sends.
    for (length, bytes, reads) in [
        (3, 3, 3),
        (5 << 20, 5 << 20, 5 << 20),
        (20 << 20, 20 << 20, 20 << 20),
        (3, 10, 3),
    ] {
        for how in ["text", "arrayBuffer", "bytes", "blob"] {
            let said = ask(&format!("{length}/{bytes}/end"), how, 1).await;
            assert_eq!(said, format!("[\"{reads}\"]"), "{length} {how}");
        }
    }
    let far: [u64; 4] = [1_000_000_000_000, (128 << 20) + 1, 128 << 20, 100_000_000];
    for length in far {
        for how in ["text", "arrayBuffer"] {
            // It ends too early, or not at all.
            let said = ask(&format!("{length}/3/end"), how, 1).await;
            assert!(said.contains("error"), "{length} {how}: {said}");
            let said = ask(&format!("{length}/3/still"), how, 40).await;
            assert_eq!(said, "[\"waits\"]", "{length} {how}");
        }
        let state = dev.get("/").await;
        assert_eq!(state, (200, "ok".into()), "{length}\n{}", dev.log());
    }
    for length in ["-5", "1.5", "1e3", "%20", "18446744073709551614"] {
        ask(&format!("{length}/3/end"), "text", 1).await;
        assert_eq!(dev.get("/").await, (200, "ok".into()), "{length}");
    }
    let full = ["isolate_over_memory", "isolate_heap_full", "condemned"];
    let log = dev.log();
    assert!(!full.iter().any(|what| log.contains(what)), "{log}");
}
