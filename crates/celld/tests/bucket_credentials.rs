// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A node without keys of its own asks the metadata service of the machine for
//! them. What that service answers says nothing about the bucket.

use std::io::{BufRead as _, BufReader, Write as _};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const ROLE: &str = "/latest/meta-data/iam/security-credentials/";

/// Answer every request with what `answer` makes of its path.
fn serve(answer: impl Fn(&str) -> (&'static str, &'static str) + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut request = BufReader::new(stream.unwrap());
            let mut first = String::new();
            let _ = request.read_line(&mut first);
            let mut line = String::new();
            while request.read_line(&mut line).is_ok_and(|read| read > 2) {
                line.clear();
            }
            let (status, body) = answer(first.split(' ').nth(1).unwrap_or_default());
            let head = format!("Content-Length: {}\r\nConnection: close", body.len());
            let _ = write!(
                request.get_mut(),
                "HTTP/1.1 {status}\r\n{head}\r\n\r\n{body}"
            );
        }
    });
    endpoint
}

/// The service answers 404 until the machine has its role. The node waits for it
/// as it waits for a silent bucket. With its keys it asks the bucket, whose
/// refusal ends the start at once.
#[test]
fn a_node_waits_for_its_credentials_and_not_for_a_bucket_that_refuses_them() {
    let has_role = Arc::new(AtomicBool::new(false));
    let metadata = {
        let has_role = has_role.clone();
        serve(move |path| match path {
            _ if !has_role.load(Ordering::Relaxed) => ("404 Not Found", ""),
            "/latest/api/token" => ("200 OK", "token"),
            ROLE => ("200 OK", "role"),
            _ => (
                "200 OK",
                r#"{"AccessKeyId":"id","SecretAccessKey":"secret","Token":"token",
                    "Expiration":"2100-01-01T00:00:00Z"}"#,
            ),
        })
    };
    let bucket = serve(|_| ("403 Forbidden", ""));
    let root = tempfile::tempdir().unwrap();
    let mut node = Command::new(env!("CARGO_BIN_EXE_celld"))
        .args(["--no-control-plane", "--bucket", "b"])
        .args(["--endpoint", &bucket, "--region", "us-east-1"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("HOME", root.path())
        .env("CELLD_WATCH", root.path())
        .env("CELLD_BUCKET_WAIT_S", "120")
        .env("AWS_METADATA_ENDPOINT", &metadata)
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let log = Arc::new(Mutex::new(String::new()));
    let outputs: [Box<dyn std::io::Read + Send>; 2] = [
        Box::new(node.stdout.take().unwrap()),
        Box::new(node.stderr.take().unwrap()),
    ];
    let readers = outputs.map(|output| {
        let log = log.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                *log.lock().unwrap() += &(line + "\n");
            }
        })
    });

    let ended = |node: &mut std::process::Child, seconds| {
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(seconds) {
            if node.try_wait().unwrap().is_some() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    };
    let gave_up = ended(&mut node, 8);
    has_role.store(true, Ordering::Relaxed);
    let refused = gave_up || ended(&mut node, 20);
    let _ = node.kill();
    let _ = node.wait();
    for reader in readers {
        reader.join().unwrap();
    }
    let log = log.lock().unwrap();
    assert!(!gave_up, "the node did not wait\n{log}");
    assert!(log.contains("awaiting_bucket"), "{log}");
    assert!(
        refused,
        "the node waits for a bucket that refuses it\n{log}"
    );
    assert!(log.contains("403 Forbidden"), "{log}");
}
