// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box runner: it boots the binary and polls TCP with wall-clock
// deadlines, outside the node's injected clock and filesystem.
#![allow(clippy::disallowed_methods)]

//! A service binding's `props` reach the target as `ctx.props`, as on
//! Cloudflare, whether the binding names an entrypoint or the default export.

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
async fn service_binding_props_reach_the_target() {
    let project = tempfile::tempdir().expect("project dir");
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/service-props");
    for file in ["wrangler.jsonc", "index.js"] {
        std::fs::copy(fixture.join(file), project.path().join(file)).expect("copy fixture");
    }
    let dev = Dev::start_in(project, &[]).await;
    let response = get(dev.port, "/").expect("an answer");
    let body = response.split_once("\r\n\r\n").expect("response body").1;
    let props: serde_json::Value = serde_json::from_str(body.trim()).expect("JSON body");
    assert_eq!(
        props,
        serde_json::json!({
            "DEFAULT_WITH_PROPS": { "caller": "default" },
            "NAMED_WITH_PROPS": { "caller": "named" },
            "WITHOUT_PROPS": {},
        })
    );
}
