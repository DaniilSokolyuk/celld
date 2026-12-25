// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A string that a stream gives goes out as its UTF-8: to the client, to a server, and to
//! another Worker or object, also on another node. Who reads the body whole refuses it.
//! What is expected here was measured with workerd 1.20261216.1.

use std::convert::Infallible;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use celld::deploy;
use http_body_util::BodyExt;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const CONFIG: &str = r#"{
  "name":"strings", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "services":[{"binding":"INNER","service":"strings","entrypoint":"Inner"},
              {"binding":"SELF","service":"strings"}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
const hex = (buffer) => Array.from(
  new Uint8Array(buffer), (byte) => byte.toString(16).padStart(2, "0")).join("");
const b = (...bytes) => new Uint8Array(bytes);
const KINDS = {
  text: ["\u043f\u0440\u0438\u0432\u0435\u0442"], mixed: ["a", b(98), "\u0436", b(99)],
  empty: ["a", "", "b"], onlyempty: [""], pair: ["\ud83d", "\ude00"],
  split: ["\ud83d", b(98), "\ude00"], large: ["\u0436".repeat(70000), "end"],
  number: [1], object: [{}], nothing: [null], late: ["a", 1],
};
let cancelled = 0;
// All chunks at once, or each after a pause that is longer than the wait for a short body.
const make = (kind, paused) => {
  const chunks = [...KINDS[kind]];
  const cancel = () => { cancelled++; };
  return paused ? new ReadableStream({
    async pull(controller) {
      await new Promise((resolve) => setTimeout(resolve, 20));
      if (chunks.length === 0) return controller.close();
      controller.enqueue(chunks.shift());
    },
    cancel,
  }, { highWaterMark: 0 }) : new ReadableStream({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk);
      controller.close();
    },
    cancel,
  });
};
// Gives a stream, or says what it got. One that reads by itself gets bytes and no strings.
const handle = async (request) => {
  const { pathname, searchParams } = new URL(request.url);
  if (pathname === "/gives")
    return new Response(make(searchParams.get("kind"), searchParams.has("paused")));
  let got = "";
  for await (const chunk of request.body) {
    if (!(chunk instanceof Uint8Array)) throw new Error("no bytes: " + typeof chunk);
    got += hex(chunk);
  }
  return new Response(got);
};
export class Cell extends DurableObject { fetch(request) { return handle(request); } }
export class Inner extends WorkerEntrypoint { fetch(request) { return handle(request); } }

const short = (text) => text.length > 1000 ? `${text.length} ${text.slice(-6)}` : text;
const outcome = (work) => work().then(short, (error) => `${error.name}: ${error.message}`);
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (["/gives", "/takes"].includes(url.pathname)) return handle(request);
    const server = "http://" + url.searchParams.get("server") + "/";
    const cell = env.CELL.get(env.CELL.idFromName("a"));
    const post = async (target, body, init) =>
      (await target.fetch(server + "takes", { method: "POST", body, ...init })).text();
    const get = async (target, kind, paused) => hex(await (await target.fetch(
      `${server}gives?kind=${kind}${paused ? "&paused" : ""}`)).arrayBuffer());
    const answers = {};
    const targets = { fetch: globalThis, inner: env.INNER, self: env.SELF, cell };
    const work = [];
    const add = (name, make) => work.push(outcome(make).then((text) => { answers[name] = text; }));
    for (const kind of Object.keys(KINDS)) for (const paused of [false, true]) {
      const mark = kind + (paused ? " paused" : "");
      for (const [name, target] of Object.entries(targets)) {
        // Eight calls to itself at the same time are too many for a Worker.
        if (name === "self") await Promise.all(work.splice(0));
        add(`to ${name}: ${mark}`, () => post(target, make(kind, paused)));
        if (name !== "fetch") add(`from ${name}: ${mark}`, () => get(target, kind, paused));
      }
      for (const how of ["text", "json", "arrayBuffer", "bytes", "blob", "formData"])
        add(`whole ${how}: ${mark}`, () => new Response(make(kind, paused), {
          headers: { "content-type": "multipart/form-data; boundary=b" } })[how]());
    }
    await Promise.all(work);
    const fixed = (length) => {
      const { readable, writable } = new FixedLengthStream(length);
      make("text").pipeTo(writable).catch(() => {});
      return readable;
    };
    answers["fixed 12"] = await outcome(() => post(globalThis, fixed(12)));
    answers["fixed 6"] = await outcome(() => post(globalThis, fixed(6)));
    answers["length 12"] = await outcome(() => post(
      globalThis, make("text"), { headers: { "content-length": "12" } }));
    answers.cancelled = String(cancelled);
    return Response.json(answers);
  },
};"#;

/// Says what it got, with the Content-Length if there was one.
async fn server() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let service = service_fn(|request: hyper::Request<hyper::body::Incoming>| async {
                let length = request.headers().get("content-length").cloned();
                let Ok(body) = request.into_body().collect().await else {
                    return Ok(hyper::Response::new("broken".to_owned()));
                };
                let hex: String = body.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
                let length = length.map(|length| format!("length {} ", length.to_str().unwrap()));
                Ok::<_, Infallible>(hyper::Response::new(length.unwrap_or_default() + &hex))
            });
            tokio::spawn(
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service),
            );
        }
    });
    address
}

struct Node {
    _child: Child,
    address: String,
    log: Arc<Mutex<String>>,
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

impl Node {
    async fn start(root: &Path, name: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let address = loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            let line = log
                .lines()
                .find_map(|line| line.strip_prefix("celld listening on "));
            if let Some(line) = line {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let node = Self {
            _child: child,
            address,
            log,
        };
        while node.get("/.well-known/celld/health").await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node
    }

    async fn get(&self, path: &str) -> reqwest::Result<Vec<u8>> {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let answer = client
            .get(format!("http://{}{path}", self.address))
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        Ok(answer.error_for_status()?.bytes().await?.to_vec())
    }
}

async fn deploy(root: &Path) {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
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
}

const REFUSED: &str = "This ReadableStream did not return bytes.";
const TEXT: &str = "d0bfd180d0b8d0b2d0b5d182";
const SENT: [(&str, &str); 7] = [
    ("text", TEXT),
    ("mixed", "6162d0b663"),
    ("empty", "6162"),
    ("onlyempty", ""),
    // Each chunk for itself: a half of a pair is U+FFFD.
    ("pair", "efbfbdefbfbd"),
    ("split", "efbfbd62efbfbd"),
    ("large", "280006 656e64"),
];

#[test]
fn a_string_in_a_stream_goes_out_as_utf8() {
    let test = async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let (first, second, server) = tokio::join!(
            Node::start(root.path(), "first"),
            Node::start(root.path(), "second"),
            server()
        );
        let mut wrong = Vec::new();
        // The object is on one of them, so the calls of the other go to another node.
        for (name, node) in [("first", &first), ("second", &second)] {
            for paused in ["", "&paused"] {
                for (kind, sent) in SENT {
                    let answer = node.get(&format!("/gives?kind={kind}{paused}")).await;
                    let hex: String = answer.unwrap().iter().map(|b| format!("{b:02x}")).collect();
                    let short = format!("{} {}", hex.len(), &hex[hex.len().saturating_sub(6)..]);
                    if hex != sent && short != sent {
                        wrong.push(format!("{name} client: {kind}{paused}: {hex:.40}"));
                    }
                }
                // The client must not take the part for the whole.
                for kind in ["number", "object", "nothing", "late"] {
                    let answer = node.get(&format!("/gives?kind={kind}{paused}")).await;
                    if let Ok(answer) = answer {
                        wrong.push(format!("{name} client: {kind}{paused}: {answer:?}"));
                    }
                }
            }
            let table = node.get(&format!("/table?server={server}")).await.unwrap();
            let table: std::collections::BTreeMap<String, String> =
                serde_json::from_slice(&table).unwrap();
            assert_eq!(table.len(), 11 * 2 * (4 + 3 + 6) + 4, "{table:#?}");
            for (cell, got) in &table {
                let kind = cell.split_once(": ").map(|(_, kind)| kind);
                let kind = kind.map(|kind| kind.trim_end_matches(" paused"));
                let sent = SENT.iter().find(|(name, _)| Some(*name) == kind);
                let right = match (cell.as_str(), sent) {
                    ("fixed 12", _) => *got == format!("length 12 {TEXT}"),
                    // A header gives a stream no length.
                    ("length 12", _) => got == TEXT,
                    ("fixed 6", _) => got.contains("Error: "),
                    ("cancelled", _) => got != "0",
                    (_, Some((_, sent))) if !cell.starts_with("whole") => got == sent,
                    // From another node the error is that of a body that broke off.
                    _ if cell.starts_with("from cell") => got.contains("Error: "),
                    _ => got.contains("TypeError: ") && got.contains(REFUSED),
                };
                if !right {
                    wrong.push(format!("{name} {cell}: {got:.120}"));
                }
            }
        }
        let logs = [&first, &second].map(|node| node.log.lock().unwrap().clone());
        assert!(wrong.is_empty(), "{wrong:#?}\n{}", logs.join("\n"));
    };
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(120), test).await })
        .expect("it hangs");
}
