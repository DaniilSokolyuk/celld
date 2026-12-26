// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The `Content-Length` of a request is that of its body, whatever the application says.
//! A header that is too small cut the body, and the server took the part for the whole.

use std::convert::Infallible;

use http_body_util::BodyExt;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"lengths", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "services":[{"binding":"INNER","service":"lengths","entrypoint":"Inner"}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
const TEXT = "twelve bytes";
const bytes = () => new TextEncoder().encode(TEXT);
const BODIES = {
  text: () => TEXT,
  stream: () => new ReadableStream({
    start(controller) { controller.enqueue(bytes()); controller.close(); },
  }),
  fixed: () => {
    const { readable, writable } = new FixedLengthStream(12);
    new Response(TEXT).body.pipeTo(writable);
    return readable;
  },
};
// Passes its request on to the server that the URL names.
const pass = async (request) => {
  const to = new URL(request.url).searchParams.get("to");
  return new Response(await (await fetch("http://" + to, request)).text());
};
export class Cell extends DurableObject { fetch(request) { return pass(request); } }
export class Inner extends WorkerEntrypoint { fetch(request) { return pass(request); } }
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const cell = env.CELL.get(env.CELL.idFromName("a"));
    const by = { fetch: globalThis, cell, service: env.INNER }[url.searchParams.get("by")];
    if (url.pathname === "/pass") return by === globalThis ? pass(request) : by.fetch(request);
    const answers = {};
    const to = url.searchParams.get("to");
    for (const [name, body] of Object.entries(BODIES))
      for (const length of ["5", "12", "99"]) try {
        const headers = { "content-length": length };
        const target = by === globalThis ? "http://" + to : request.url;
        const answer = await by.fetch(target, { method: "POST", headers, body: body() });
        answers[`${name} ${length}`] = await answer.text();
      } catch (error) {
        answers[`${name} ${length}`] = `${error.name}: ${error.message}`;
      }
    return Response.json(answers);
  },
};"#;

/// Says how the length of the body was given, and what came.
async fn server() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let service = service_fn(|request: hyper::Request<hyper::body::Incoming>| async {
                let length = request.headers().get("content-length").cloned();
                let length = length.map(|length| length.to_str().unwrap().to_owned());
                let body = match request.into_body().collect().await {
                    Ok(body) => String::from_utf8(body.to_bytes().to_vec()).unwrap(),
                    Err(_) => "broken".to_owned(),
                };
                let length = length.unwrap_or("chunked".to_owned());
                Ok::<_, Infallible>(hyper::Response::new(format!("{length}: {body}")))
            });
            tokio::spawn(
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service),
            );
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_content_length_does_not_cut_a_body() {
    let to = server().await;
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let mut wrong = Vec::new();
    for by in ["fetch", "cell", "service"] {
        let (status, table) = dev.get(&format!("/table?by={by}&to={to}")).await;
        assert_eq!(status, 200, "{table}\n{}", dev.log());
        let table: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&table).unwrap();
        assert_eq!(table.len(), 9);
        for (cell, got) in table {
            // On its way through another Worker a stream can come to be there at once, and
            // then its length is known. A length that is given is the right one.
            let known = got == "12: twelve bytes";
            let chunked = cell.starts_with("stream") && got == "chunked: twelve bytes";
            if !known && !chunked {
                wrong.push(format!("{by} {cell}: {got}"));
            }
        }

        // An upload that is passed on keeps its length: a store can insist on one.
        for size in [12, 3 << 20] {
            let sent = "a".repeat(size);
            let url = format!("{}/pass?by={by}&to={to}", dev.url);
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let answer = client.post(url).body(sent.clone()).send().await.unwrap();
            let answer = answer.text().await.unwrap();
            if answer != format!("{size}: {sent}") {
                wrong.push(format!("{by} passes {size} bytes: {answer:.60}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}\n{}", dev.log());
}
