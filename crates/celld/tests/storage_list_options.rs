// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box runner: it boots the binary and polls TCP with wall-clock
// deadlines, outside the node's injected clock and filesystem.
#![allow(clippy::disallowed_methods)]

//! Storage list options are read by property access, as on Cloudflare, so an
//! options object whose fields are getters, as wasm-bindgen generates, applies.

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
async fn listing_with_getter_options_applies_the_prefix() {
    let project = tempfile::tempdir().expect("project dir");
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/storage-list-options");
    for file in ["wrangler.jsonc", "index.js"] {
        std::fs::copy(fixture.join(file), project.path().join(file)).expect("copy fixture");
    }
    let dev = Dev::start_in(project, &[]).await;
    let response = get(dev.port, "/").expect("an answer");
    let body = response.split_once("\r\n\r\n").expect("response body").1;
    assert_eq!(
        body.trim(),
        r#"{"asynchronous":["wake/1"],"synchronous":["wake/1"],"plain":["wake/1"]}"#,
        "{response}"
    );
}
