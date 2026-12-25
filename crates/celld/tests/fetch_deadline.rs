// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `CELLD_FETCH_TIMEOUT_S` is for a server that does not answer or goes silent,
//! not for a body that takes long. The timeout is two seconds here.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"fetches", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"export default {
  async fetch(request) {
    const url = new URL(request.url);
    // One part, and then a source that pauses.
    const paused = () => new ReadableStream({
      start(controller) { controller.enqueue(new Uint8Array(3)); },
    });
    try {
      const response = await fetch("http://" + url.searchParams.get("to"),
        url.pathname === "/upload" ? { method: "POST", body: paused() } : {});
      if (url.pathname === "/pass") return response;
      if (url.pathname === "/read") return new Response(await response.text());
      const [one, other] = response.body.tee();
      return new Response(await new Response(one).text() + await new Response(other).text());
    } catch (error) {
      return new Response("error: " + error.message);
    }
  },
};"#;

/// `/slow` sends a part each half second for four seconds, `/silent` one part and
/// then nothing, and `/mute` nothing at all. `/elsewhere` redirects there before it has the
/// body, and `/elsewhere-close` hangs up after that.
async fn upstream() -> std::net::SocketAddr {
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = server.accept().await.unwrap();
            tokio::spawn(async move {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(socket.read_u8().await?);
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                let path = head.split(' ').nth(1);
                if path.is_some_and(|path| path.starts_with("/elsewhere")) {
                    let head = b"HTTP/1.1 303 See Other\r\nLocation: /mute\r\n\
                                 Content-Length: 0\r\n\r\n";
                    socket.write_all(head).await?;
                    if path == Some("/elsewhere-close") {
                        return Ok(());
                    }
                    while socket.read_u8().await.is_ok() {}
                    return Ok(());
                }
                let parts = match path {
                    Some("/slow") => 8,
                    Some("/silent") => 1,
                    _ => 0,
                };
                if parts > 0 {
                    let head = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\
                                 Transfer-Encoding: chunked\r\n\r\n";
                    socket.write_all(head).await?;
                }
                for part in 0..parts {
                    socket
                        .write_all(format!("1\r\n{part}\r\n").as_bytes())
                        .await?;
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                if parts == 8 {
                    socket.write_all(b"0\r\n\r\n").await?;
                }
                // Until the node hangs up.
                socket.read_u8().await.map(drop)
            });
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_goes_on_is_not_cut() {
    let upstream = upstream().await;
    let node = Dev::start(CONFIG, WORKER, &[("CELLD_FETCH_TIMEOUT_S", "2")]).await;
    let ask = async |path: &str, to: &str| {
        let started = Instant::now();
        let (_, body) = node.get(&format!("{path}?to={upstream}{to}")).await;
        (body, started.elapsed())
    };
    // The Worker reads it, passes it on, and reads it in two branches.
    for (path, times) in [("/read", 1), ("/pass", 1), ("/tee", 2)] {
        let (body, _) = ask(path, "/slow").await;
        assert_eq!(body, "01234567".repeat(times), "{path}");
    }
    let silent = "error: response stream: no data for 2 s";
    let mute = "error: fetch: no response within 2 s";
    for (to, error) in [("/silent", silent), ("/mute", mute)] {
        let (body, elapsed) = ask("/read", to).await;
        assert!(body.contains(error), "{to}: {body}");
        assert!(elapsed < Duration::from_secs(6), "{to}: {elapsed:?}");
    }
}

/// The source of the upload pauses, which is no silence of the server. But the redirect has
/// dropped the upload, and the next server does not answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_upload_does_not_hold_the_timeout() {
    let upstream = upstream().await;
    let node = Dev::start(CONFIG, WORKER, &[("CELLD_FETCH_TIMEOUT_S", "2")]).await;
    for to in ["/elsewhere-close", "/elsewhere"] {
        let started = Instant::now();
        let ask = format!("/upload?to={upstream}{to}");
        let answer = tokio::time::timeout(Duration::from_secs(15), node.get(&ask)).await;
        let (_, body) = answer.unwrap_or_else(|_| panic!("{to}: no end\n{}", node.log()));
        assert!(
            body.contains("error: fetch: no response within 2 s"),
            "{to}: {body}"
        );
        assert!(started.elapsed() < Duration::from_secs(8), "{to}");
    }
}
