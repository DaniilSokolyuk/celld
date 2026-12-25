// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An `AbortSignal` goes on to hold after the head of the answer has come: its abort ends
//! the body with the reason, and closes the connection to the server at once.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"aborts", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "services":[{"binding":"INNER","service":"aborts","entrypoint":"Inner"},
              {"binding":"SELF","service":"aborts"}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// "one" and then nothing more, and no end.
const drip = () => new Response(new ReadableStream({
  start(controller) { controller.enqueue(new TextEncoder().encode("one")); },
}));
export class Cell extends DurableObject { fetch() { return drip(); } }
export class Inner extends WorkerEntrypoint { fetch() { return drip(); } }

// What a promise rejects with has to be the reason itself.
const reason = new Error("enough");
const outcome = (promise) => promise.then(
  (value) => "ended with " + JSON.stringify(value),
  (error) => error === reason ? "the reason" : `${error?.name}: ${error?.message}`);

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const host = "http://" + url.searchParams.get("host");
    const call = {
      fetch: (init) => fetch(host + "/drip", init),
      object: (init) => env.CELL.get(env.CELL.idFromName("a")).fetch("http://cell/", init),
      service: (init) => env.INNER.fetch("http://inner/", init),
      self: (init) => env.SELF.fetch("http://self/drip", init),
    }[url.searchParams.get("by") ?? "fetch"];
    const controller = new AbortController();
    const { signal } = controller;
    const abortSoon = () => { setTimeout(() => controller.abort(reason), 100); };
    switch (url.pathname) {
      case "/drip": return drip();
      case "/read": {
        const reader = (await call({ signal })).body.getReader();
        const first = new TextDecoder().decode((await reader.read()).value);
        abortSoon();
        const waiting = await outcome(reader.read());
        return Response.json([first, waiting, await outcome(reader.read())]);
      }
      case "/text": {
        const answer = await call({ signal });
        abortSoon();
        return Response.json([await outcome(answer.text())]);
      }
      case "/unread": {
        const answer = await call({ signal });
        controller.abort(reason);
        return Response.json([await outcome(answer.text())]);
      }
      case "/clone": {
        const answer = await call({ signal });
        const copy = answer.clone();
        abortSoon();
        return Response.json(await Promise.all([outcome(answer.text()), outcome(copy.text())]));
      }
      case "/pipe": {
        const answer = await call({ signal });
        abortSoon();
        const piped = answer.body.pipeTo(new WritableStream());
        return Response.json([await outcome(piped)]);
      }
      case "/after": {
        const answer = await fetch(host + "/whole", { signal });
        const text = await answer.text();
        controller.abort(reason);
        const kept = await fetch(host + "/whole");
        return Response.json([text, await kept.text()]);
      }
      // The answer goes on to the client, as it is or through a stream of the Worker.
      case "/pass": case "/through": case "/flood": {
        const path = url.pathname === "/flood" ? "/flood" : "/drip";
        const answer = await fetch(host + path, { signal });
        ctx.waitUntil(sleep(500).then(() => controller.abort(reason)));
        return url.pathname !== "/through" ? answer
          : new Response(answer.body.pipeThrough(new TransformStream()));
      }
      // One signal for many calls.
      case "/many": {
        for (let i = 0; i < 300; i++)
          if (await (await fetch(host + "/whole", { signal })).text() !== "whole") throw 0;
        const answers = await Promise.all([1, 2, 3].map(() => call({ signal })));
        abortSoon();
        return Response.json(await Promise.all(answers.map((one) => outcome(one.text()))));
      }
    }
  },
};"#;

/// `/whole` answers in full. `/drip` sends three bytes of an answer without an end, and
/// `/flood` sends for ever. The number is that of the last two that are still connected.
async fn upstream() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let all = open.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let open = all.clone();
            tokio::spawn(async move {
                while let Ok(path) = request(&mut socket).await {
                    if path == "/whole" {
                        let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nwhole";
                        socket.write_all(answer).await?;
                        continue;
                    }
                    open.fetch_add(1, Ordering::SeqCst);
                    let head = b"HTTP/1.1 200 OK\r\nContent-Length: 1000000000000\r\n\r\none";
                    socket.write_all(head).await?;
                    let (mut from, mut to) = socket.split();
                    let flood = async {
                        while path == "/flood" && to.write_all(&[b'x'; 65536]).await.is_ok() {}
                        std::future::pending::<()>().await
                    };
                    tokio::select! {
                        _ = from.read_u8() => {}
                        () = flood => {}
                    }
                    open.fetch_sub(1, Ordering::SeqCst);
                    break;
                }
                std::io::Result::Ok(())
            });
        }
    });
    (address, open)
}

/// The path of the next request.
async fn request(socket: &mut TcpStream) -> std::io::Result<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await?);
    }
    let head = String::from_utf8(head).unwrap();
    Ok(head.split(' ').nth(1).unwrap().to_owned())
}

async fn closes(open: &AtomicUsize, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while open.load(Ordering::SeqCst) > 0 {
        assert!(Instant::now() < deadline, "{what}: the connection is open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_abort_ends_the_body_with_its_reason() {
    let (host, open) = upstream().await;
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    const R: &str = "the reason";
    for by in ["fetch", "object", "service", "self"] {
        for (path, expected) in [
            ("/read", &["one", R, R][..]),
            ("/text", &[R]),
            ("/unread", &[R]),
            ("/clone", &[R, R]),
            ("/pipe", &[R]),
            ("/many", &[R, R, R]),
        ] {
            let answer = dev.get(&format!("{path}?by={by}&host={host}")).await;
            let expected = serde_json::to_string(expected).unwrap();
            assert_eq!(answer, (200, expected), "{by} {path}\n{}", dev.log());
            closes(&open, path).await;
        }
    }
    let after = dev.get(&format!("/after?host={host}")).await;
    assert_eq!(after, (200, r#"["whole","whole"]"#.to_owned()));
}

/// The client gets an error, because an end in good order would make the part look whole.
#[tokio::test(flavor = "multi_thread")]
async fn an_abort_cuts_an_answer_that_goes_on_to_the_client() {
    let (host, open) = upstream().await;
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for path in ["/pass", "/through"] {
        let url = format!("{}{path}?host={host}", dev.url);
        let mut answer = client.get(url).send().await.unwrap();
        assert_eq!(answer.chunk().await.unwrap().unwrap(), "one", "{path}");
        let rest = tokio::time::timeout(Duration::from_secs(5), answer.chunk()).await;
        assert!(rest.expect(path).is_err(), "{path}\n{}", dev.log());
        closes(&open, path).await;
    }
    // This client reads nothing, so nobody asks for the next part of the body.
    let url = format!("{}/flood?host={host}", dev.url);
    let answer = client.get(url).send().await.unwrap();
    assert_eq!(open.load(Ordering::SeqCst), 1);
    closes(&open, "/flood").await;
    drop(answer);
}
