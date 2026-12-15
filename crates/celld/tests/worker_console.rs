// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test uses the host filesystem, process and clock.
#![allow(clippy::disallowed_methods)]

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn console_line(json: bool) -> String {
    let root = tempfile::tempdir().unwrap();
    let script = root.path().join("worker.js");
    std::fs::write(
        &script,
        r#"export default { async fetch() {
            await Promise.resolve();
            console.log(JSON.stringify({level: "ERROR", request: {id: "probe"}}, null, 2));
            return new Response("ok");
        } };"#,
    )
    .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
    command
        .current_dir(root.path())
        .args(["--no-control-plane", "--listen", "127.0.0.1:0"])
        .env("CELLD_TEST_SCRIPT_PATH", script)
        .env("CELLD_TEST_SCRIPT_NAME", "console-test")
        .env_remove("CELLD_WATCH")
        .env("RUST_LOG", "info")
        .env_remove("CELLD_BUCKET")
        .env_remove("CELLD_CONSOLE_JSON")
        .stdout(Stdio::piped());
    if json {
        command.env("CELLD_CONSOLE_JSON", "1");
    }
    let mut node = Node(command.spawn().unwrap());
    let stdout = node.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    let next = || {
        rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap()
    };
    let mut lines = std::iter::repeat_with(next);
    let address = lines
        .find_map(|line| {
            Some(
                line.strip_prefix("celld listening on ")?
                    .split_whitespace()
                    .next()?
                    .to_owned(),
            )
        })
        .unwrap();
    let mut client = TcpStream::connect(address).unwrap();
    write!(
        client,
        "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    lines
        .find(|line| line.contains("cell_console:") || line.contains("probe"))
        .unwrap()
}

#[test]
fn piped_worker_console_uses_json_only_when_requested() {
    assert!(console_line(false).contains("cell_console:"));
    let line = console_line(true);
    let record: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(record["worker"], "console-test");
    assert_eq!(record["severity"], "ERROR");
    assert_eq!(record["request"]["id"], "probe");
}
