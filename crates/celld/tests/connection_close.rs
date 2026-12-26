// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An application can answer without reading the body of its request. When the node ends
//! the connection after such an answer, the answer says so. A client that keeps its
//! connections would lose its next request otherwise.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Stdio;
use std::time::Duration;

use celld::deploy;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::process::{Child, Command};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"close", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"OBJECT","class_name":"Ignores"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Ignores"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Ignores extends DurableObject {
  constructor(state) { super(state); this.state = state; }
  fetch(request) {
    if (request.url.endsWith("/object-holds"))
      this.state.waitUntil(new Promise((resolve) => setTimeout(resolve, 3000)));
    return new Response("answered");
  }
}
const count = async (body) => {
  let bytes = 0;
  for await (const chunk of body) bytes += chunk.byteLength;
  return bytes;
};
let counted;
const routes = {
  "/ignored": () => new Response("answered"),
  "/object": (request, env) => env.OBJECT.get(env.OBJECT.idFromName("a")).fetch(request),
  "/object-holds": (request, env) => routes["/object"](request, env),
  "/empty": () => new Response(null, { status: 304 }),
  "/busy": (request, env, context) => {
    context.waitUntil(new Promise((resolve) => setTimeout(resolve, 300)));
    return new Response("answered");
  },
  "/whole": async (request) => new Response(String(await count(request.body))),
  "/echo": (request) => new Response(request.body),
  "/after": (request, env, context) => {
    counted = count(request.body);
    context.waitUntil(counted);
    return new Response("answered");
  },
  "/counted": async () => new Response(String(await counted)),
  "/holds": (request, env, context) => {
    context.waitUntil(new Promise((resolve) => setTimeout(resolve, 3000)));
    return new Response("answered");
  },
  // It takes one part and leaves the others for a while.
  "/one-part": (request, env, context) => {
    const reader = request.body.getReader();
    context.waitUntil((async () => {
      await new Promise((resolve) => setTimeout(resolve, 100));
      await reader.read();
      await new Promise((resolve) => setTimeout(resolve, 3000));
    })());
    return new Response("answered");
  },
  "/nothing": () => new Response(new ReadableStream({ start: (it) => it.close() })),
  "/breaks": () => new Response(new ReadableStream({ start: (it) => it.error(new Error("no")) })),
  "/late": () => new Response(new ReadableStream({
    async pull(it) {
      await new Promise((resolve) => setTimeout(resolve, 200));
      it.enqueue(new TextEncoder().encode("answered"));
      it.close();
    },
  })),
};
export default {
  fetch(request, env, context) {
    return routes[new URL(request.url).pathname](request, env, context);
  },
};
"#;

/// One connection, on which the client does not look for its end between two requests.
struct Client {
    stream: TcpStream,
    read: Vec<u8>,
}

impl Client {
    fn new(dev: &str) -> Self {
        let stream = TcpStream::connect(dev.trim_start_matches("http://")).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let read = Vec::new();
        Self { stream, read }
    }

    /// The bytes until `end`, and what comes with them stays for later.
    fn until(&mut self, end: impl Fn(&[u8]) -> Option<usize>) -> Vec<u8> {
        loop {
            if let Some(at) = end(&self.read) {
                let rest = self.read.split_off(at);
                return std::mem::replace(&mut self.read, rest);
            }
            let mut part = [0; 16 << 10];
            let length = self.stream.read(&mut part).unwrap();
            assert!(length > 0, "the connection ended, with {:?}", self.read);
            self.read.extend_from_slice(&part[..length]);
        }
    }

    /// The head of the answer in lower case, and its body.
    fn ask(&mut self, method: &str, path: &str, sent: &[&[u8]]) -> (String, Vec<u8>) {
        write!(self.stream, "{method} {path} HTTP/1.1\r\nhost: x\r\n").unwrap();
        for part in sent {
            // The node can have closed its side when the last part goes out.
            if self.stream.write_all(part).is_err() {
                break;
            }
        }
        let find = |of: &'static [u8]| {
            move |read: &[u8]| {
                let at = read.windows(of.len()).position(|part| part == of);
                at.map(|at| at + of.len())
            }
        };
        let head = String::from_utf8(self.until(find(b"\r\n\r\n"))).unwrap();
        let head = head.to_ascii_lowercase();
        let mut body = Vec::new();
        if method == "HEAD" || head.contains(" 304 ") {
            return (head, body);
        }
        if let Some((_, length)) = head.split_once("content-length: ") {
            let length: usize = length.split_once('\r').unwrap().0.parse().unwrap();
            body = self.until(|read| (read.len() >= length).then_some(length));
            return (head, body);
        }
        loop {
            let size = String::from_utf8(self.until(find(b"\r\n"))).unwrap();
            let size = usize::from_str_radix(size.trim(), 16).unwrap() + 2;
            let part = self.until(|read| (read.len() >= size).then_some(size));
            if size == 2 {
                return (head, body);
            }
            body.extend_from_slice(&part[..size - 2]);
        }
    }

    fn post(&mut self, path: &str, body: &[u8]) -> (String, Vec<u8>) {
        let head = format!("content-length: {}\r\n\r\n", body.len());
        self.ask("POST", path, &[head.as_bytes(), body])
    }

    fn takes_another(&mut self) -> bool {
        let next = b"POST /ignored HTTP/1.1\r\nhost: x\r\ncontent-length: 1\r\n\r\nx";
        let mut part = [0; 64];
        let sent = self.stream.write_all(next).is_ok();
        sent && matches!(self.stream.read(&mut part), Ok(1..)) && part.starts_with(b"HTTP/1.1 200")
    }

    fn post_chunk(&mut self, path: &str, body: &[u8]) -> (String, Vec<u8>) {
        let head = format!("transfer-encoding: chunked\r\n\r\n{:x}\r\n", body.len());
        let whole = [head.as_bytes(), body, b"\r\n0\r\n\r\n"].concat();
        self.ask("POST", path, &[&whole])
    }
}

fn closes(head: &str) -> bool {
    head.contains("\r\nconnection: close\r\n")
}

async fn start() -> Dev {
    Dev::start(CONFIG, WORKER, &[]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_to_an_upload_that_nobody_reads_says_whether_the_connection_ends() {
    let dev = start().await;
    let body = vec![7; 1 << 20];
    let paths = ["/ignored", "/object", "/empty", "/busy"];
    let silent = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for path in paths {
            for method in ["POST", "HEAD"] {
                let (url, body, silent) = (&dev.url, &body, &silent);
                scope.spawn(move || {
                    let length = format!("content-length: {}\r\n\r\n", body.len());
                    for _ in 0..100 {
                        let sent = [length.as_bytes(), body];
                        let mut client = Client::new(url);
                        let (head, _) = client.ask(method, path, &sent);
                        // What the answer says is true.
                        if !closes(&head) && !client.takes_another() {
                            silent.lock().unwrap().push((method, path));
                        }
                    }
                });
            }
        }
    });
    let silent = silent.into_inner().unwrap();
    assert!(silent.is_empty(), "{} of 800: {silent:?}", silent.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_small_body_that_nobody_reads_keeps_the_connection() {
    let dev = start().await;
    for path in ["/ignored", "/object"] {
        let mut client = Client::new(&dev.url);
        for size in [1, 1 << 10, 16 << 10, 64 << 10] {
            for _ in 0..25 {
                let (head, body) = client.post(path, &vec![7; size]);
                assert!(
                    !closes(&head) && body == b"answered",
                    "{path} {size}: {head}"
                );
                let (head, body) = client.post_chunk(path, &vec![7; size]);
                assert!(
                    !closes(&head) && body == b"answered",
                    "{path} {size}: {head}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_is_read_to_its_end_keeps_the_connection() {
    let dev = start().await;
    let body: Vec<u8> = (0..3 << 20).map(|at: u32| (at / 1000) as u8).collect();
    let mut client = Client::new(&dev.url);
    for _ in 0..5 {
        let (head, said) = client.post("/whole", &body);
        assert!(!closes(&head) && said == b"3145728", "{head}");
        let small = &body[..200_000];
        let (head, said) = client.post_chunk("/echo", small);
        assert!(!closes(&head) && said == small, "{head}");
    }
    // The answer is there while half of the body is still with the client.
    for _ in 0..5 {
        let (first, rest) = body.split_at(body.len() / 2);
        let length = format!("content-length: {}\r\n\r\n", body.len());
        let (head, said) = client.ask("POST", "/after", &[length.as_bytes(), first]);
        assert!(!closes(&head) && said == b"answered", "{head}");
        client.stream.write_all(rest).unwrap();
        let (head, said) = client.post("/counted", b"");
        assert!(!closes(&head) && said == b"3145728", "{head}");
    }
}

/// The application holds the body for three seconds after its answer, and has read one part
/// of it or none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_does_not_wait_for_a_body_that_is_held() {
    let dev = start().await;
    // The first request starts the Worker.
    Client::new(&dev.url).post("/ignored", b"");
    for path in ["/holds", "/one-part"] {
        let mut client = Client::new(&dev.url);
        let begun = std::time::Instant::now();
        // More than the node reads ahead, and no more than the client can send at once.
        let sent = [&b"content-length: 3000000\r\n\r\n"[..], &[7; 200_000]];
        let (head, said) = client.ask("POST", path, &sent);
        assert!(!closes(&head) && said == b"answered", "{path}: {head}");
        assert!(
            begun.elapsed() < Duration::from_millis(1500),
            "{path} waited"
        );
        // The rest is thrown away, and the connection takes another request.
        client.stream.write_all(&vec![7; 2_800_000]).unwrap();
        assert!(client.takes_another(), "{path}");
    }
}

/// A node on the store in `root`.
async fn node(root: &std::path::Path, name: &str) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join(name))
        .env("CELLD_NODE", name)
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
    panic!("node {name} exited before listening");
}

/// The object is on another node than the one that has the connection of the client.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_of_another_node_does_not_wait_either() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.path().join("index.js"), WORKER).unwrap();
    let store = root.path().join("objects.sqlite3");
    let bucket = celld::dev::open_local_bucket(&store).unwrap();
    let built = deploy::build(&deploy::Options {
        config: Some(root.path().to_owned()),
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
    let (_first, owner) = node(root.path(), "first").await;
    let (head, _) = Client::new(&owner).post("/object", b"");
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    let (_second, other) = node(root.path(), "second").await;
    let (head, _) = Client::new(&other).post("/object", b"");
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    for path in ["/object", "/object-holds"] {
        let mut client = Client::new(&other);
        let begun = std::time::Instant::now();
        // A body below 1 MiB is read before the Worker starts.
        let sent = [&b"content-length: 3000000\r\n\r\n"[..], &[7; 200_000]];
        let (head, said) = client.ask("POST", path, &sent);
        assert_eq!(said, b"answered", "{path}: {head}");
        assert!(
            begun.elapsed() < Duration::from_millis(1500),
            "{path} waited"
        );
        if !closes(&head) {
            client.stream.write_all(&vec![7; 2_800_000]).unwrap();
            assert!(client.takes_another(), "{path}");
        }
    }
}

/// The first part of a stream is asked for before the head of the answer goes out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_answer_to_an_unread_upload_keeps_its_form() {
    let dev = start().await;
    let upload = vec![7; 1 << 20];
    for (path, body) in [("/nothing", &b""[..]), ("/late", b"answered")] {
        let mut client = Client::new(&dev.url);
        let (head, said) = client.post(path, &upload);
        assert_eq!(said, body, "{path}: {head}");
        assert!(closes(&head) || client.takes_another(), "{path}: {head}");
    }
    let mut client = Client::new(&dev.url);
    let length = format!(
        "POST /breaks HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n",
        upload.len()
    );
    client.stream.write_all(length.as_bytes()).unwrap();
    let _ = client.stream.write_all(&upload);
    let mut said = Vec::new();
    let _ = client.stream.read_to_end(&mut said);
    // It breaks off, so nobody takes it for a whole one.
    assert!(!said.ends_with(b"0\r\n\r\n"), "{said:?}");
    let (_, said) = Client::new(&dev.url).post("/ignored", b"");
    assert_eq!(said, b"answered");
}

/// The client has sent only the head, and keeps the body until the node asks for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_the_client_holds_back_is_not_asked_for() {
    let dev = start().await;
    let held = b"content-length: 2000000\r\nexpect: 100-continue\r\n\r\n";
    let (head, body) = Client::new(&dev.url).ask("POST", "/ignored", &[held]);
    assert!(head.starts_with("http/1.1 200 ") && closes(&head), "{head}");
    assert_eq!(body, b"answered");
}
