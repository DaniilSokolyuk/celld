// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An I/O error that ends a transaction leaves the instance of an object
//! unusable, and only that instance: the object starts again, with what it had
//! acknowledged and without what failed.
//!
//! The error is a real one, on Linux and on macOS: the node may not write a file
//! beyond 8 MiB, and a transaction of 15 MiB spills into the WAL.

use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use celld::{deploy, ws_client};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"broken", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const use = (storage, url) => {
  const { sql } = storage;
  sql.exec("CREATE TABLE IF NOT EXISTS kept (value BLOB)");
  if (url.searchParams.has("put")) sql.exec("INSERT INTO kept VALUES (?)", url.searchParams.get("put"));
  if (url.searchParams.has("fill")) storage.transactionSync(() => {
    for (let i = 0; i < 10; i++) sql.exec("INSERT INTO kept VALUES (zeroblob(1500000))");
  });
  return sql.exec("SELECT value FROM kept ORDER BY rowid").toArray().map((row) => row.value).join();
};
export class Child extends DurableObject {
  use(url) { return use(this.ctx.storage, new URL(url)); }
}
export class Room extends DurableObject {
  runs = [];
  async run(refused) { this.runs.push([Date.now(), refused]); }
  // Rewrites one row, so that the WAL grows to the limit and the database does not.
  async alarm() {
    const { sql } = this.ctx.storage;
    let refused = 0;
    for (const size of [500000, 50000, 5000, 1]) {
      for (let i = 0; i < 40; i++) {
        try { sql.exec("UPDATE kept SET value = randomblob(?)", size); } catch { refused++; break; }
      }
    }
    this.env.ROOM.getByName("log").run(refused);
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/runs") return Response.json(this.runs);
    if (url.pathname === "/alarm") {
      await this.ctx.storage.setAlarm(Date.now() + 100);
      return new Response();
    }
    if (request.headers.get("upgrade") === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      return new Response(null, { status: 101, webSocket: client });
    }
    try {
      if (url.pathname !== "/facet") return new Response(use(this.ctx.storage, url));
      const child = this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
      return new Response(await child.use(request.url));
    } catch (error) {
      return new Response(error.message, { status: 500 });
    }
  }
}
export default {
  fetch(request, env) {
    return env.ROOM.getByName(new URL(request.url).searchParams.get("n")).fetch(request);
  },
};
"#;

/// The process has one host runtime, so the tests share it.
fn run(test: impl std::future::Future<Output = ()>) {
    static HOST: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    let host = HOST.get_or_init(|| {
        let host = tokio::runtime::Runtime::new().unwrap();
        celld::asyncrt::set_host_handle(host.handle().clone());
        host
    });
    host.block_on(test);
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

async fn node(root: &Path) -> (Child, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
    command
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_NODE", "node")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    // SAFETY: both calls are safe between fork and exec.
    unsafe {
        command.pre_exec(|| {
            let limit = libc::rlimit {
                rlim_cur: 8 << 20,
                rlim_max: 8 << 20,
            };
            // Without the signal, a write beyond the limit is an error.
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            match libc::setrlimit(libc::RLIMIT_FSIZE, &limit) {
                0 => Ok(()),
                _ => Err(std::io::Error::last_os_error()),
            }
        });
    }
    let mut child = command.spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let address = loop {
        let line = lines.next_line().await.unwrap().expect("the node exited");
        if let Some(address) = line.strip_prefix("celld listening on ") {
            break address.split_whitespace().next().unwrap().to_owned();
        }
    };
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    (child, address)
}

#[test]
fn an_object_with_a_broken_database_starts_again() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let (_node, address) = node(root.path()).await;
        let get = async |path: &str, name: &str, query: &str| {
            let url = format!("http://{address}/{path}?n={name}{query}");
            let response = reqwest::get(url).await.unwrap();
            (response.status().as_u16(), response.text().await.unwrap())
        };
        let mut failures = Vec::new();
        // Alone, in a facet, and with a client whose socket keeps the object busy.
        for (path, name) in [("root", "alone"), ("facet", "facet"), ("root", "busy")] {
            assert_eq!(get(path, name, "&put=a").await, (200, "a".into()));
            let _socket = match name {
                "busy" => {
                    let url = format!("ws://{address}/?n={name}");
                    let opened = ws_client::connect(&url, Default::default()).await;
                    Some(opened.unwrap_or_else(|error| panic!("{error}")))
                }
                _ => None,
            };
            let (status, error) = get(path, name, "&fill").await;
            assert_eq!(status, 500, "the transaction fits: {error}");
            assert!(error.contains("disk"), "{error}");

            let started = Instant::now();
            let last = loop {
                let reply = get(path, name, "").await;
                if reply.0 == 200 || started.elapsed() > Duration::from_secs(15) {
                    break reply;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            eprintln!("{name}: {last:?} after {:?}", started.elapsed());
            // What was acknowledged is there, and nothing of the transaction.
            if last != (200, "a".into()) {
                failures.push(format!("{name}: {last:?}"));
                continue;
            }
            assert_eq!(get(path, name, "&put=b").await, (200, "a,b".into()));
        }
        assert!(failures.is_empty(), "{failures:#?}");
    });
}

/// Neither the end of the alarm nor a retry can be written. The alarm runs again,
/// because nothing says that it ran, but it waits as a failed one does.
#[test]
fn an_alarm_on_a_full_disk_does_not_run_without_a_pause() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let (_node, address) = node(root.path()).await;
        let get = async |path: &str, name: &str, query: &str| {
            let url = format!("http://{address}/{path}?n={name}{query}");
            let response = reqwest::get(url).await.unwrap();
            (response.status().as_u16(), response.text().await.unwrap())
        };
        assert_eq!(get("root", "full", "&put=a").await.0, 200);
        assert_eq!(get("alarm", "full", "").await.0, 200);
        tokio::time::sleep(Duration::from_secs(9)).await;
        let (_, runs) = get("runs", "log", "").await;
        let runs: Vec<(u64, u32)> = serde_json::from_str(&runs).unwrap();
        let pauses: Vec<_> = runs.windows(2).map(|pair| pair[1].0 - pair[0].0).collect();
        eprintln!("{} runs, {runs:?}, {pauses:?}", runs.len());
        assert!(
            runs.len() > 1,
            "the end of the alarm was recorded: {runs:?}"
        );
        // The other object hears of a run late on a busy machine. Without the pause it is 0.2 s.
        assert!(pauses.iter().all(|pause| *pause >= 1_000), "{pauses:?}");
    });
}
