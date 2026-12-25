// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A redirect for a request whose body is a stream does what it does for one with the same
//! bytes in memory, except where the body would have to go out a second time.

use std::collections::BTreeMap;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"redirects", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"
const stream = () => new ReadableStream({
  start(controller) {
    controller.enqueue(new TextEncoder().encode("hello"));
    controller.close();
  },
});
export default {
  async fetch(request) {
    const to = "http://" + new URL(request.url).searchParams.get("to");
    const cells = {};
    for (const method of ["POST", "PUT"])
      for (const status of [301, 302, 303, 307, 308])
        for (const redirect of ["follow", "error", "manual"])
          cells[`${method} ${status} ${redirect}`] = await Promise.all(
            [stream(), "hello"].map(async (body) => {
              try {
                const answer = await fetch(`${to}/${status}`, { method, redirect, body });
                return `${answer.status} ${await answer.text()}`;
              } catch (error) {
                return `${error.name}: ${error.message}`;
              }
            }));
    return Response.json(cells);
  },
};"#;

/// `/301` and the like redirect to `/sink`, which says what has come.
async fn serve(mut socket: TcpStream) -> std::io::Result<()> {
    let mut request = String::new();
    let whole = |request: &str| {
        let (head, body) = request.split_once("\r\n\r\n")?;
        let head = head.to_lowercase();
        let done = if head.contains("transfer-encoding: chunked") {
            body.ends_with("0\r\n\r\n")
        } else {
            !head.contains("content-length: 5") || body.len() == 5
        };
        done.then(|| body.contains("hello"))
    };
    let hello = loop {
        if let Some(hello) = whole(&request) {
            break hello;
        }
        request.push(socket.read_u8().await? as char);
    };
    let mut words = request.split(' ');
    let (method, path) = (words.next().unwrap(), words.next().unwrap());
    let answer = match path {
        "/sink" => {
            let text = format!("{method} {}", if hello { "hello" } else { "nothing" });
            format!("200 OK\r\nContent-Length: {}\r\n\r\n{text}", text.len())
        }
        path => format!(
            "{} Go\r\nLocation: /sink\r\nContent-Length: 0\r\n\r\n",
            &path[1..]
        ),
    };
    let answer = format!(
        "HTTP/1.1 {}",
        answer.replacen("\r\n", "\r\nConnection: close\r\n", 1)
    );
    socket.write_all(answer.as_bytes()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_body_is_redirected_as_a_buffered_one() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = server.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = server.accept().await {
            tokio::spawn(serve(socket));
        }
    });
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    let (status, table) = node.get(&format!("/?to={to}")).await;
    assert_eq!(status, 200, "{table}\n{}", node.log());
    let table: BTreeMap<String, [String; 2]> = serde_json::from_str(&table).unwrap();
    assert_eq!(table.len(), 30);

    let mut wrong = Vec::new();
    for (cell, [streamed, buffered]) in &table {
        let words: Vec<&str> = cell.split(' ').collect();
        let (method, status, mode) = (words[0], words[1], words[2]);
        // These send the body again to the new address.
        let again = matches!(status, "307" | "308") || method == "PUT" && status != "303";
        let right = match mode {
            "manual" => streamed == buffered && *streamed == format!("{status} "),
            "error" => {
                streamed == buffered
                    && streamed.starts_with("TypeError: fetch: ")
                    && streamed.ends_with("fetch redirect mode is error")
            }
            _ if again => {
                *buffered == format!("200 {method} hello")
                    && streamed.starts_with("TypeError: A request with a one-time-use body")
            }
            _ => streamed == buffered && streamed == "200 GET nothing",
        };
        if !right {
            wrong.push(format!("{cell}: {streamed:?}, buffered {buffered:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
