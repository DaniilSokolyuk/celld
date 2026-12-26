// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An object writes in the body of a loop over `sql.exec()`, while requests overlap.

mod support;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;

use celld::deploy;
use support::Dev;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"loop", "main":"index.js", "no_bundle":true, "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
  async fetch(request) {
    const { storage } = this.ctx, { sql } = storage;
    const [, , size, waits] = new URL(request.url).pathname.split("/");
    sql.exec("CREATE TABLE IF NOT EXISTS item (id INTEGER PRIMARY KEY, n INTEGER, body BLOB)");
    if (sql.exec("SELECT count(*) AS n FROM item").one().n === 0) {
      sql.exec("WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 1000) INSERT INTO item SELECT i, 0, NULL FROM c");
    }
    const errors = {};
    for (const { id, n } of sql.exec("SELECT id, n FROM item ORDER BY id")) {
      try {
        if (id % 250 === 0) await storage.put("at", id);
        if (id % 333 === 0) storage.transactionSync(() => sql.exec("UPDATE item SET n = 0 WHERE id = 1"));
        if (id % 500 === 0) await storage.setAlarm(Date.now() + 3_600_000);
        sql.exec("UPDATE item SET n = ?, body = randomblob(?) WHERE id = ?", n + 1, Number(size), id);
      } catch (error) { errors[error.message] = (errors[error.message] ?? 0) + 1; }
      if (waits && id % 100 === 0) await scheduler.wait(1);
    }
    return new Response(JSON.stringify(errors));
  }
}
export default {
  fetch(request, { ROOM }) { return ROOM.getByName(new URL(request.url).pathname.split("/")[1]).fetch(request); },
};
"#;

/// What was refused, of loops that run at the same time. `get` sends to one of the nodes.
async fn refused<F>(get: impl Fn(usize, String) -> F) -> BTreeMap<String, usize>
where
    F: std::future::Future<Output = (u16, String)>,
{
    let mut wrong = BTreeMap::new();
    for (path, rounds) in [("100", 12), ("1000", 6), ("1000/waits", 6)] {
        // Six clients of one object, and two of each of three others.
        let clients = (0..12).map(|client| {
            let get = &get;
            async move {
                let object = if client < 6 { 0 } else { client % 3 + 1 };
                let mut answers = Vec::new();
                for _ in 0..rounds {
                    answers.push(get(client, format!("/o{object}/{path}")).await);
                }
                answers
            }
        });
        for (status, answer) in futures_util::future::join_all(clients).await.concat() {
            if (status, answer.as_str()) != (200, "{}") {
                *wrong
                    .entry(format!("{path}: {status} {answer}"))
                    .or_default() += 1;
            }
        }
    }
    wrong
}

/// SQLite does not wait for the lock of a checkpoint beside an open cursor, and it refused
/// all that the object wrote once the replicator had committed behind the cursor.
#[tokio::test]
async fn a_loop_over_a_cursor_writes_beside_other_requests() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let wrong = refused(|_, path| {
        let dev = &dev;
        async move { dev.get(&path).await }
    });
    let wrong = wrong.await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

async fn node(root: &Path, name: &str) -> (Child, String) {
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

/// The same in a pair, where each commit also goes to the other node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_over_a_cursor_writes_in_a_pair() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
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
    let nodes = [node(root, "one").await, node(root, "two").await];
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let wrong = refused(|from, path| {
        let request = client.get(format!("http://{}{path}", nodes[from % 2].1));
        async move {
            let answer = request.send().await.unwrap();
            (answer.status().as_u16(), answer.text().await.unwrap())
        }
    });
    let wrong = wrong.await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}
