// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A header value can hold any byte. A Worker gets it as UTF-8, as on workerd,
//! and never loses the header for it.

use std::path::Path;
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::Duration;

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

const WORKER: &str = r#"
export default {
  async fetch(request) {
    const names = ["cookie", "x-utf8", "x-latin1", "x-ascii"];
    const values = names.map((name) => request.headers.get(name));
    return new Response(JSON.stringify([...values, await request.text()]), {
      headers: { "x-back": request.headers.get("x-utf8") },
    });
  },
};
"#;

async fn node(root: &Path, name: &str) -> (Child, String) {
    node_with(root, name, &[]).await
}

async fn node_with(root: &Path, name: &str, env: &[(&str, &str)]) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args([
            "--no-control-plane",
            "--bucket",
            "celld-dev",
            "--listen",
            "127.0.0.1:0",
        ])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join(name))
        .env("CELLD_NODE", name)
        .env("RUST_LOG", "warn")
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
    while let Some(line) = lines.next_line().await.unwrap() {
        if let Some(address) = line.strip_prefix("celld listening on ") {
            return (child, address.split_whitespace().next().unwrap().to_owned());
        }
    }
    panic!("the node exited before listening");
}

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(60), test).await })
        .expect("the header test timed out");
}

async fn deploy(root: &Path, config: &str, worker: &str) {
    std::fs::write(root.join("wrangler.json"), config).unwrap();
    std::fs::write(root.join("index.js"), worker).unwrap();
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

#[test]
fn a_worker_gets_every_header() {
    run(worker_gets_every_header());
}

async fn worker_gets_every_header() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let config = r#"{"name":"headers","main":"index.js","no_bundle":true,"compatibility_date":"2026-01-01"}"#;
    deploy(root, config, WORKER).await;
    let (_node, address) = node(root, "node").await;

    // A small body comes as bytes, one without a length as a stream.
    for (method, framing, body) in [
        ("GET", "", ""),
        ("POST", "Content-Length: 4\r\n", "body"),
        (
            "POST",
            "Transfer-Encoding: chunked\r\n",
            "4\r\nbody\r\n0\r\n\r\n",
        ),
    ] {
        let mut socket = tokio::net::TcpStream::connect(&address).await.unwrap();
        let mut request = format!("{method} / HTTP/1.1\r\nHost: h\r\n{framing}").into_bytes();
        request.extend("Cookie: a=1; b=й; c=2\r\nX-Utf8: й\r\nX-Latin1: ".bytes());
        request.extend(b"\xe9\r\nX-Ascii: plain\r\nConnection: close\r\n\r\n");
        request.extend(body.bytes());
        socket.write_all(&request).await.unwrap();
        let mut reply = Vec::new();
        socket.read_to_end(&mut reply).await.unwrap();
        let reply = String::from_utf8(reply).unwrap();
        let sent = if body.is_empty() { "" } else { "body" };
        let seen = serde_json::json!(["a=1; b=й; c=2", "й", "\u{fffd}", "plain", sent]);
        assert!(reply.contains(&seen.to_string()), "{method}: {reply}");
        assert!(reply.contains("x-back: й\r\n"), "{method}: {reply}");
    }
}

/// An object says what it was given, in the body and in headers of its own.
const ROOM_WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/anew") {
      // The first node gives up an instance that it made without the name.
      const id = env.ROOM.idFromName("другая").toString();
      const room = env.ROOM.get(env.ROOM.idFromString(id));
      return new Response(await room.stop().catch((error) => String(error)));
    }
    if (url.pathname === "/other") return env.ROOM.getByName("другая").fetch(request);
    if (url.pathname === "/cut") {
      // An emoji cut in half.
      return new Response("", { headers: { "x-cut": "😀".slice(0, 1), "x-back": "й" } });
    }
    const room = env.ROOM.getByName("комната");
    if (url.pathname === "/rpc") return new Response(await room["имя"]("ж"));
    if (url.pathname !== "/declined") return room.fetch(request);
    const target = "http://" + url.searchParams.get("host");
    const declined = await fetch(target, { headers: { Upgrade: "websocket" } });
    return Response.json([
      declined.status, declined.headers.get("x-back"), declined.headers.getSetCookie(),
    ]);
  },
};
export class Room extends DurableObject {
  stop() { this.ctx.abort("anew"); }
  ["имя"](word) { return this.ctx.id.name + " " + word; }
  fetch(request) {
    const names = ["cookie", "x-utf8", "x-latin1", "x-ascii", "x-cells-scope"];
    const seen = [...names.map((name) => request.headers.get(name)), this.ctx.id.name];
    const headers = new Headers({ "x-back": "й", "x-seen": JSON.stringify(seen) });
    headers.append("Set-Cookie", "a=й");
    headers.append("Set-Cookie", "b=2");
    // The marks that one node puts on its answer to another are not for these.
    headers.set("x-cells-route-error", "stale-owner");
    headers.set("x-cells-handler-failure", "1");
    if (request.headers.get("upgrade") !== "websocket") return new Response("", { headers });
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client, headers });
  }
}
"#;

/// The head of the answer to `request`, whose connection can stay open.
async fn head(address: &str, request: &[u8]) -> String {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(request).await.unwrap();
    let mut reply = Vec::new();
    while !reply.ends_with(b"\r\n\r\n") {
        reply.push(socket.read_u8().await.unwrap());
    }
    String::from_utf8(reply).unwrap()
}

#[test]
fn an_object_on_another_node_gets_every_header() {
    run(object_on_another_node_gets_every_header());
}

async fn object_on_another_node_gets_every_header() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let config = r#"{
      "name":"headers", "main":"index.js", "no_bundle":true,
      "compatibility_date":"2026-01-01",
      "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
      "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
    }"#;
    deploy(root, config, ROOM_WORKER).await;
    let (_owner, first) = node(root, "owner").await;
    let get = async |address: &str, path: &str| {
        let url = format!("http://{address}{path}");
        reqwest::get(url).await.unwrap().text().await.unwrap()
    };
    // The first call gives the object to the first node.
    let mut failures = Vec::new();
    let mut check = |what: String, ok: bool, got: &str| {
        if !ok {
            failures.push(format!("{what}: {got}"));
        }
    };
    let mut second = None;
    let mut peer = String::new();
    for side in ["owner", "peer"] {
        let address = if side == "owner" {
            first.clone()
        } else {
            let (child, address) = node(root, "peer").await;
            second = Some(child);
            peer = address.clone();
            address
        };
        let upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                       Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
        for (kind, framing) in [("fetch", ""), ("upgrade", upgrade)] {
            let mut request = format!("GET / HTTP/1.1\r\nHost: h\r\n{framing}").into_bytes();
            request.extend("Cookie: a=1; b=й; c=2\r\nX-Utf8: й\r\nX-Latin1: ".bytes());
            request.extend(b"\xe9\r\nX-Ascii: plain\r\nX-Cells-Scope: mine\r\n\r\n");
            let reply = head(&address, &request).await;
            // The name that the tunnel keeps for itself is the one exception.
            let scope = (side == "owner").then_some("mine");
            let seen =
                serde_json::json!(["a=1; b=й; c=2", "й", "\u{fffd}", "plain", scope, "комната"]);
            check(
                format!("{side} {kind} marks"),
                !reply.contains("x-cells-"),
                &reply,
            );
            for wanted in [
                format!("x-seen: {seen}\r\n"),
                "x-back: й\r\n".into(),
                "set-cookie: a=й\r\nset-cookie: b=2\r\n".into(),
            ] {
                check(
                    format!("{side} {kind} {wanted:?}"),
                    reply.contains(&wanted),
                    &reply,
                );
            }
        }
        let named = get(&address, "/rpc").await;
        check(format!("{side} rpc"), named == "комната ж", &named);
    }

    // The first node keeps the object, and hears its name from the second.
    get(&first, "/anew").await;
    let other = head(&peer, b"GET /other HTTP/1.1\r\nHost: h\r\n\r\n").await;
    check("name".into(), other.contains(r#""другая"]"#), &other);

    let cut = head(&first, b"GET /cut HTTP/1.1\r\nHost: h\r\n\r\n").await;
    let whole = cut.contains("x-cut: \u{fffd}\r\n") && cut.contains("x-back: й\r\n");
    check("cut".into(), whole, &cut);

    // A server that answers an upgrade with an ordinary response.
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = server.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = server.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        let answer = "HTTP/1.1 403 Forbidden\r\nX-Back: й\r\nSet-Cookie: a=й\r\n\
                      Set-Cookie: b=2\r\nContent-Length: 0\r\n\r\n";
        socket.write_all(answer.as_bytes()).await.unwrap();
    });
    let declined = get(&first, &format!("/declined?host={host}")).await;
    check(
        "declined upgrade".into(),
        declined == r#"[403,"й",["a=й","b=2"]]"#,
        &declined,
    );
    drop(second);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A proxy can tell the answer for a Worker that failed from an answer that the
/// Worker wrote, also when there is no body to read.
#[test]
fn a_failed_worker_is_marked() {
    run(failed_worker_is_marked());
}

async fn failed_worker_is_marked() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let config =
        r#"{"name":"failed","main":"index.js","no_bundle":true,"compatibility_date":"2026-01-01"}"#;
    let worker = r#"export default {
      async fetch(request) {
        if (new URL(request.url).pathname === "/throw") throw new Error("no");
        if (new URL(request.url).pathname === "/socket") {
          const [client, server] = Object.values(new WebSocketPair());
          server.accept();
          return new Response(null, { status: 101, webSocket: client });
        }
        return new Response("Worker failed: my own", { status: 500 });
      },
    };"#;
    deploy(root, config, worker).await;
    let (_node, address) = node(root, "node").await;
    let upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                   Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    for (request, marked) in [
        ("GET /throw HTTP/1.1\r\nHost: h\r\n".to_owned(), true),
        ("HEAD /throw HTTP/1.1\r\nHost: h\r\n".to_owned(), true),
        (format!("GET /throw HTTP/1.1\r\nHost: h\r\n{upgrade}"), true),
        ("GET /socket HTTP/1.1\r\nHost: h\r\n".to_owned(), true),
        ("GET /own HTTP/1.1\r\nHost: h\r\n".to_owned(), false),
    ] {
        let reply = head(&address, format!("{request}\r\n").as_bytes()).await;
        assert!(reply.starts_with("HTTP/1.1 500"), "{request}: {reply}");
        let seen = reply.contains("x-celld-error: worker\r\n");
        assert_eq!(seen, marked, "{request}: {reply}");
    }
}

/// The mark is celld's word. A Worker that sends it, or passes on an answer
/// that has it, does not get it out. A full node refuses an upgrade as it
/// refuses any other request: the Worker did not fail, and never ran.
#[test]
fn only_a_failed_worker_is_marked() {
    run(only_failed_worker_is_marked());
}

async fn only_failed_worker_is_marked() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let config =
        r#"{"name":"marks","main":"index.js","no_bundle":true,"compatibility_date":"2026-01-01"}"#;
    let worker = r#"export default {
      async fetch(request) {
        if (new URL(request.url).pathname === "/slow") await new Promise(() => setInterval(() => {}, 9));
        return new Response("mine", { status: 500, headers: { "X-Celld-Error": "worker" } });
      },
    };"#;
    deploy(root, config, worker).await;
    let (_node, address) = node_with(root, "node", &[("CELLD_MAX_REQUESTS", "1")]).await;
    let own = head(&address, b"GET / HTTP/1.1\r\nHost: h\r\n\r\n").await;

    let mut slow = tokio::net::TcpStream::connect(&address).await.unwrap();
    let request = b"GET /slow HTTP/1.1\r\nHost: h\r\n\r\n";
    slow.write_all(request).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                   Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    let mut replies = vec![("the Worker's own", "500", own)];
    for (kind, headers) in [("a request", ""), ("an upgrade", upgrade)] {
        let request = format!("GET / HTTP/1.1\r\nHost: h\r\n{headers}\r\n");
        replies.push((kind, "503", head(&address, request.as_bytes()).await));
    }
    let wrong: Vec<_> = (replies.iter())
        .filter(|(_, status, reply)| {
            !reply.starts_with(&format!("HTTP/1.1 {status}")) || reply.contains("x-celld-error")
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The values of `_headers`, straight to a client and through the binding.
#[test]
fn an_asset_keeps_its_headers() {
    run(asset_keeps_its_headers());
}

async fn asset_keeps_its_headers() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let config = r#"{
      "name":"assets", "main":"index.js", "no_bundle":true,
      "compatibility_date":"2026-01-01",
      "assets":{"directory":"public","binding":"ASSETS"}
    }"#;
    let worker = r#"export default {
      async fetch(request, env) {
        const asset = await env.ASSETS.fetch(new URL("/a.txt", request.url));
        return new Response(asset.headers.get("x-word"));
      },
    };"#;
    std::fs::create_dir(root.join("public")).unwrap();
    std::fs::write(root.join("public/a.txt"), "a").unwrap();
    let rules = "/*\n  X-Word: й\n/a.txt\n  X-Word: ж\n";
    std::fs::write(root.join("public/_headers"), rules).unwrap();
    deploy(root, config, worker).await;
    let (_node, address) = node(root, "node").await;
    let direct = reqwest::get(format!("http://{address}/a.txt"))
        .await
        .unwrap();
    let direct = String::from_utf8_lossy(direct.headers()["x-word"].as_bytes()).into_owned();
    let url = format!("http://{address}/binding");
    let bound = reqwest::get(url).await.unwrap().text().await.unwrap();
    assert_eq!((direct.as_str(), bound.as_str()), ("й, ж", "й, ж"));
}
