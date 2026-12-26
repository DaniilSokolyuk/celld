// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The bodies of public requests share a part of the memory of the node while they
//! go through it. A request without room waits its turn, and none is refused. Small
//! ones do not wait, and a long handler does not keep its room.

use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"bodies", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

/// Answers with the length of the body, after a time.
const WORKER: &str = r#"
export default {
  async fetch(request) {
    const params = new URL(request.url).searchParams;
    if (params.has("unread")) return new Response("answered");
    const { byteLength } = await request.arrayBuffer();
    const ms = Number(params.get("ms"));
    await new Promise((resolve) => setTimeout(resolve, ms));
    return new Response(String(byteLength));
  },
};
"#;

const KIB: usize = 1 << 10;

/// The status and the body, and how long it took.
async fn post(url: String, bytes: usize, ms: u64) -> (u16, String, Duration) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let started = Instant::now();
    let request = client.post(format!("{url}/?ms={ms}")).body(vec![7; bytes]);
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (status, response.text().await.unwrap(), started.elapsed())
}

/// A budget of 1 MiB, which is eight bodies of 128 KiB.
async fn start() -> Dev {
    Dev::start(CONFIG, WORKER, &[("CELLD_REQUEST_BODY_BUDGET_MB", "1")]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_wait_their_turn_and_small_ones_do_not() {
    let dev = start().await;
    let send = |bytes, ms| tokio::spawn(post(dev.url.clone(), bytes, ms));

    // Three times as many as there is room for take three turns, and all pass.
    let started = Instant::now();
    let all: Vec<_> = (0..24).map(|_| send(128 * KIB, 1_500)).collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (status, body, took) = send(4 * KIB, 0).await.unwrap();
    assert_eq!((status, body.as_str()), (200, "4096"));
    assert!(took < Duration::from_secs(1), "a small one took {took:?}");
    assert_eq!(dev.get("/?ms=0").await, (200, "0".into()));
    assert_eq!(dev.get("/.well-known/celld/health").await.0, 200);
    for answer in all {
        let (status, body, _) = answer.await.unwrap();
        assert_eq!((status, body.as_str()), (200, "131072"));
    }
    let took = started.elapsed();
    assert!(took > Duration::from_millis(4_400), "{took:?}");

    // A stream counts what the host holds of it, and not its length.
    let (status, body, _) = send(5 * KIB * KIB, 0).await.unwrap();
    assert_eq!((status, body.as_str()), (200, "5242880"));
}

/// Handlers that call a model run for minutes after they have read their body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_handlers_do_not_shut_the_node() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_REQUEST_BODY_BUDGET_MB", "4")]).await;
    let send = |bytes, ms| tokio::spawn(post(dev.url.clone(), bytes, ms));
    let long: Vec<_> = (0..200).map(|_| send(64 * KIB, 60_000)).collect();
    // Four turns of 64 of them, five seconds each.
    let mut worst = Duration::ZERO;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(40) {
        let (status, body, took) = send(64 * KIB, 0).await.unwrap();
        assert_eq!((status, body.as_str()), (200, "65536"));
        worst = worst.max(took);
        let (status, _, took) = send(KIB, 0).await.unwrap();
        assert_eq!(status, 200);
        assert!(took < Duration::from_secs(2), "a small one took {took:?}");
    }
    assert!(worst < Duration::from_secs(25), "{worst:?}");
    let (_, _, took) = send(64 * KIB, 0).await.unwrap();
    assert!(took < Duration::from_secs(2), "{took:?} after all have run");
    for answer in long {
        assert_eq!(answer.await.unwrap().0, 200);
    }
}

/// While a Worker collects a large body it is there twice, and then once. So the next one
/// waits for the collecting, and not for all of the handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_handler_keeps_the_room_of_one_body_and_not_of_two() {
    // Large bodies have the half of it, 250 MiB: enough for three times 70, not for four.
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_MAX_RSS_MB", "500")]).await;
    let send = |ms| tokio::spawn(post(dev.url.clone(), 70 * KIB * KIB, ms));
    let long = send(20_000);
    tokio::time::sleep(Duration::from_secs(4)).await;
    let (status, body, took) = send(0).await.unwrap();
    assert_eq!((status, body.as_str()), (200, "73400320"));
    assert!(took < Duration::from_secs(10), "{took:?}");
    assert!(!long.is_finished());
    assert_eq!(long.await.unwrap().0, 200);
}

/// The room is for bytes, and not for the length that a client says.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_that_only_announce_a_large_body_take_no_room() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_MAX_RSS_MB", "500")]).await;
    let address = dev.url.trim_start_matches("http://").to_string();
    let mut slow = Vec::new();
    for _ in 0..20 {
        let mut client = tokio::net::TcpStream::connect(&address).await.unwrap();
        let head = "POST /?ms=0 HTTP/1.1\r\nhost: x\r\ncontent-length: 100000000\r\n\r\n";
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(&[7; 1000]).await.unwrap();
        slow.push(client);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (status, body, took) = post(dev.url.clone(), 70 * KIB * KIB, 0).await;
    assert_eq!((status, body.as_str()), (200, "73400320"));
    assert!(took < Duration::from_secs(10), "{took:?}");
}

/// A client that goes away gives up its place, and what it held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_goes_away_holds_no_place() {
    let dev = start().await;
    let address = dev.url.trim_start_matches("http://").to_string();
    for _ in 0..40 {
        // It announces a body, sends a part of it, and closes.
        let mut client = tokio::net::TcpStream::connect(&address).await.unwrap();
        let head = "POST /?ms=0 HTTP/1.1\r\nhost: x\r\ncontent-length: 131072\r\n\r\n";
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(&[7; 1000]).await.unwrap();
    }
    let (status, _, took) = post(dev.url.clone(), 128 * KIB, 0).await;
    assert_eq!(status, 200);
    assert!(took < Duration::from_secs(3), "{took:?}");
}

/// A Worker can answer without a look at the body, as for a wrong key. The client still
/// sends then, and gets the answer and no reset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_gets_the_answer_to_an_upload_that_nobody_reads() {
    use futures_util::StreamExt;
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for mib in [1, 2, 16] {
        let calls = futures_util::stream::iter(0..300).map(|_| {
            let call = client.post(format!("{}/?unread", dev.url));
            let call = call.body(vec![7; mib << 20]);
            async move { call.send().await?.text().await }
        });
        let failed: Vec<_> = calls
            .buffer_unordered(4)
            .filter_map(|said| std::future::ready(said.err()))
            .collect()
            .await;
        assert!(
            failed.is_empty(),
            "{mib} MiB: {} of 300, {:?}",
            failed.len(),
            failed[0]
        );
    }
    // One that never ends does not keep its connection.
    let address = dev.url.trim_start_matches("http://");
    let mut endless = tokio::net::TcpStream::connect(address).await.unwrap();
    let head = "POST /?unread HTTP/1.1\r\nhost: x\r\ncontent-length: 900000000\r\n\r\n";
    endless.write_all(head.as_bytes()).await.unwrap();
    let started = Instant::now();
    while endless.write_all(&[7; 1000]).await.is_ok() {
        assert!(started.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What the node answers to these bytes, while the client keeps the rest to itself.
async fn first_line(address: &str, sent: Vec<u8>) -> String {
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    client.write_all(&sent).await.unwrap();
    let line = tokio::io::AsyncBufReadExt::lines(tokio::io::BufReader::new(client));
    let line = tokio::time::timeout(Duration::from_secs(10), async {
        { line }.next_line().await
    });
    let line = line.await.expect("the node waits for the whole body");
    line.unwrap().unwrap_or_default()
}

/// A GET can have a body, and so can a request for a WebSocket. A large one is a stream
/// as well and does not lie in the memory of the node, and a small one waits its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_body_of_a_get_is_a_body() {
    let dev = start().await;
    let address = dev.url.trim_start_matches("http://").to_string();
    let upgrade = "connection: upgrade\r\nupgrade: websocket\r\nsec-websocket-version: 13\r\n\
                   sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    for more in ["", upgrade] {
        for length in ["content-length: 5242880", "transfer-encoding: chunked"] {
            let head = format!("GET /?unread HTTP/1.1\r\nhost: x\r\n{more}{length}\r\n\r\n");
            // One chunk of 1000 bytes for the second, a part of the body for the first.
            let sent = [head.into_bytes(), b"3e8\r\n".to_vec(), vec![7; 1000]].concat();
            let line = first_line(&address, sent).await;
            assert_eq!(line, "HTTP/1.1 200 OK", "{length} {more}");
        }
        // Three times as many as there is room for.
        let started = Instant::now();
        let all = (0..24).map(|_| {
            let head = "GET /?ms=1500 HTTP/1.1\r\nhost: x\r\ncontent-length: 131072\r\n";
            let sent = [format!("{head}{more}\r\n").into_bytes(), vec![7; 128 * KIB]].concat();
            first_line(&address, sent)
        });
        for line in futures_util::future::join_all(all).await {
            assert_eq!(line, "HTTP/1.1 200 OK", "{more}");
        }
        let took = started.elapsed();
        assert!(took > Duration::from_millis(4_400), "{took:?} {more}");
    }
    // The Worker reads all of it.
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for bytes in [0, 100, 5 << 20] {
        let get = client
            .get(format!("{}/?ms=0", dev.url))
            .body(vec![7; bytes]);
        let said = get.send().await.unwrap().text().await.unwrap();
        assert_eq!(said, bytes.to_string());
    }
}
