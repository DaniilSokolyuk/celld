// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box runner: it boots the binary and polls TCP with wall-clock
// deadlines, outside the node's injected clock and filesystem.
#![allow(clippy::disallowed_methods)]

//! An incoming request's redirect mode is `manual`, as on Cloudflare, so a
//! Worker that forwards it gets a redirect back instead of following it.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Duration;

// Each test binary uses its own part of the harness.
#[allow(dead_code)]
mod support;

use support::Dev;

fn get(port: u16, path: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

#[tokio::test]
async fn forwarding_an_incoming_request_returns_its_redirect() {
    let project = tempfile::tempdir().expect("project dir");
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/incoming-redirect");
    for file in ["wrangler.jsonc", "index.js"] {
        std::fs::copy(fixture.join(file), project.path().join(file)).expect("copy fixture");
    }
    let dev = Dev::start_in(project, &[]).await;
    let response = get(dev.port, "/").expect("an answer");
    let body = response.split_once("\r\n\r\n").expect("response body").1;
    assert_eq!(body.trim(), "manual 302", "{response}");
}
