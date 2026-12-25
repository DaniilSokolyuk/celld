// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `CELLD_FETCH_WRITE_TIMEOUT_S` is for a server that takes no data of an upload. Only
//! Linux has the option of the socket behind it, so elsewhere such an upload goes on.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"uploads", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"export default {
  async fetch(request) {
    const url = new URL(request.url);
    const init = { method: "POST", body: new Uint8Array(30 << 20) };
    init.redirect = url.pathname.slice(1);
    try {
      return await fetch("http://" + url.searchParams.get("to"), init);
    } catch (error) {
      return new Response("error: " + error.message);
    }
  },
};"#;

/// A server that is alive and reads nothing for eight seconds, and then all.
async fn upstream() -> std::net::SocketAddr {
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = server.accept().await.unwrap();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(8)).await;
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(socket.read_u8().await?);
                }
                let mut body = vec![0; 30 << 20];
                socket.read_exact(&mut body).await?;
                let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nall";
                socket.write_all(answer).await
            });
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_takes_no_data_ends_the_upload() {
    let to = upstream().await;
    let answers = async |seconds: &str| {
        let env = [("CELLD_FETCH_WRITE_TIMEOUT_S", seconds)];
        let node = Dev::start(CONFIG, WORKER, &env).await;
        // Each mode has a client of its own.
        let paths = ["follow", "manual", "error"].map(|mode| format!("/{mode}?to={to}"));
        let [follow, manual, error] = &paths;
        let (follow, manual, error) =
            tokio::join!(node.get(follow), node.get(manual), node.get(error));
        [follow, manual, error].map(|(_, body)| body)
    };
    let (short, none) = tokio::join!(answers("2"), answers("0"));
    assert_eq!(none, ["all", "all", "all"]);
    if cfg!(target_os = "linux") {
        for body in short {
            assert!(body.contains("Connection timed out"), "{body}");
        }
    } else {
        assert_eq!(short, ["all", "all", "all"]);
    }
}
