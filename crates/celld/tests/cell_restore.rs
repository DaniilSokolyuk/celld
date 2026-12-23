// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `celld cell restore` on a cell that a running node had: the database at an
//! earlier transaction, although the node keeps a newer file on its disk, and
//! back again.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use celld::cell_restore::{restore, Point};
use celld::deploy;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const WORKER: &str = r#"
export default {
  fetch(request, env) { return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request); }
};
export class Room {
  constructor(state) {
    this.state = state;
    state.storage.sql.exec("CREATE TABLE IF NOT EXISTS said (id INTEGER PRIMARY KEY, what TEXT)");
  }
  fetch(request) {
    const what = new URL(request.url).searchParams.get("say");
    if (what) this.state.storage.sql.exec("INSERT INTO said (what) VALUES (?)", what);
    const all = [...this.state.storage.sql.exec("SELECT what FROM said ORDER BY id")];
    return new Response(JSON.stringify([this.state.id.toString(), all.map((row) => row.what).join()]));
  }
}
"#;

/// The node, its public address and its internal one.
async fn node(root: &Path) -> (Child, String, String) {
    let internal = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .unwrap()
        .to_string();
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0", "--internal-listen", &internal])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join("node"))
        .env("CELLD_NODE", "node")
        .env("CELLD_DURABILITY", "bucket")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
    while let Some(line) = lines.next_line().await.unwrap() {
        if let Some(address) = line.strip_prefix("celld listening on ") {
            let public = address.split_whitespace().next().unwrap().to_owned();
            return (child, public, internal);
        }
    }
    panic!("the node exited before listening");
}

async fn deploy(root: &Path) -> celld::bucket::Bucket {
    std::fs::write(
        root.join("wrangler.json"),
        r#"{
          "name":"rooms", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01",
          "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
          "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
        }"#,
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
    bucket
}

/// What the room has heard, and its cell's scope.
async fn said(address: &str, say: &str) -> (String, String) {
    let body = reqwest::get(format!("http://{address}/{say}"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let (id, all): (String, String) = serde_json::from_str(&body).expect(&body);
    (all, format!("Room:{id}"))
}

async fn evict(internal: &str, scope: &str, query: &str) {
    let url = format!("http://{internal}/evict/{scope}{query}");
    let answer = reqwest::Client::new().post(url).send().await.unwrap();
    assert!(
        answer.status().is_success(),
        "{}",
        answer.text().await.unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cell_goes_back_to_a_transaction_and_returns() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let bucket = deploy(root.path()).await;
    let (_node, address, internal) = node(root.path()).await;
    for word in ["?say=a", "?say=b"] {
        said(&address, word).await;
    }
    let (_, scope) = said(&address, "").await;

    // An ordinary eviction keeps the record: the cell is still this node's.
    evict(&internal, &scope, "").await;
    let first = Point { epoch: 1, txid: 1 };
    let refused = restore(&bucket, &scope, first).await.unwrap_err();
    assert!(refused.to_string().contains("?release"), "{refused}");
    // One with the release gives a dormant cell up too.
    evict(&internal, &scope, "?release").await;
    let missing = Point {
        epoch: 1,
        txid: 999,
    };
    let refused = restore(&bucket, &scope, missing).await.unwrap_err();
    assert!(
        refused.to_string().contains("nothing is changed"),
        "{refused}"
    );

    // The last transaction of what is there now: restoring to it names it.
    let (all, _) = said(&address, "?say=c").await;
    assert_eq!(all, "a,b,c");
    evict(&internal, &scope, "?release").await;
    let earlier = {
        // The point after "b" is the end of the first epoch.
        let mut point = first;
        while restorable(&bucket, &scope, point.txid + 1).await {
            point.txid += 1;
        }
        point
    };
    let back = restore(&bucket, &scope, earlier).await.unwrap();
    assert_eq!(said(&address, "").await.0, "a,b");
    assert_eq!(said(&address, "?say=d").await.0, "a,b,d");

    evict(&internal, &scope, "?release").await;
    restore(&bucket, &scope, back.before).await.unwrap();
    assert_eq!(said(&address, "").await.0, "a,b,c");
}

/// Whether the first epoch has an object that ends with `txid`.
async fn restorable(bucket: &celld::bucket::Bucket, scope: &str, txid: u64) -> bool {
    use futures_util::StreamExt as _;
    let prefix = format!("cells/{scope}/ltx/e1");
    let prefix = celld_ltx::object_store::path::Path::from(prefix);
    let mut objects = bucket.store.list(Some(&prefix));
    while let Some(object) = objects.next().await {
        let key = object.unwrap().location.to_string();
        if key.ends_with(&format!("-{txid:016x}.ltx")) {
            return true;
        }
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cell_that_is_not_there() {
    let root = tempfile::tempdir().unwrap();
    let bucket = celld::dev::open_local_bucket(&root.path().join("objects.sqlite3")).unwrap();
    let point = Point { epoch: 1, txid: 1 };
    let refused = restore(&bucket, "Room:ab", point).await.unwrap_err();
    assert!(refused.to_string().contains("there is no cell"));
}
