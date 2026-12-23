// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A header value can hold any byte. A Worker gets it as UTF-8, as on workerd,
//! and never loses the header for it.

use std::path::Path;
use std::process::Stdio;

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

async fn node(root: &Path) -> (Child, String) {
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
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_NODE", "node")
        .env("RUST_LOG", "warn")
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_gets_every_header() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::write(
        root.join("wrangler.json"),
        r#"{"name":"headers","main":"index.js","no_bundle":true,"compatibility_date":"2026-01-01"}"#,
    )
    .unwrap();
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
    let (_node, address) = node(root).await;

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
