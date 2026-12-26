// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `celld cell restore` on a cell that a running node had: the database at an
//! earlier transaction, although the node keeps a newer file on its disk, and
//! back again.

use std::path::Path;
use std::process::Stdio;
use std::sync::LazyLock;

use celld::cell_restore::{restore, restore_with, Point};
use celld::deploy;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

/// The library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const room = url.searchParams.get("room") ?? "one";
    if (url.pathname !== "/d1") return env.ROOM.get(env.ROOM.idFromName(room)).fetch(request);
    await env.DB.exec("CREATE TABLE IF NOT EXISTS said (id INTEGER PRIMARY KEY, what TEXT)");
    const what = url.searchParams.get("say");
    if (what) await env.DB.prepare("INSERT INTO said (what) VALUES (?)").bind(what).run();
    const { results } = await env.DB.prepare("SELECT what FROM said ORDER BY id").all();
    return Response.json(["", results.map((row) => row.what).join()]);
  }
};
export class Child extends DurableObject {
  say(what, fill) {
    const { sql } = this.ctx.storage;
    sql.exec("CREATE TABLE IF NOT EXISTS large (fill BLOB)");
    for (; fill > 0; fill--) sql.exec("INSERT INTO large VALUES (randomblob(1000000))");
    sql.exec("CREATE TABLE IF NOT EXISTS said (id INTEGER PRIMARY KEY, what TEXT)");
    if (what) sql.exec("INSERT INTO said (what) VALUES (?)", what);
    return [...sql.exec("SELECT what FROM said ORDER BY id")].map((row) => row.what).join();
  }
}
export class Room {
  constructor(state) {
    this.state = state;
    state.storage.sql.exec("CREATE TABLE IF NOT EXISTS said (id INTEGER PRIMARY KEY, what TEXT)");
  }
  say(what) { this.state.storage.sql.exec("INSERT INTO said (what) VALUES (?)", what); }
  alarm() { this.say("rang"); }
  async fetch(request) {
    const { pathname, searchParams } = new URL(request.url);
    const what = searchParams.get("say");
    if (searchParams.has("alarm")) {
      await this.state.storage.setAlarm(Date.now() + Number(searchParams.get("alarm")));
    }
    if (pathname === "/facet") {
      const name = searchParams.get("name") ?? "f";
      if (searchParams.has("delete")) this.state.facets.delete(name);
      const facet = this.state.facets.get(name, () => ({ class: this.state.exports.Child }));
      const said = await facet.say(what, Number(searchParams.get("fill")));
      return Response.json([this.state.id.toString(), said]);
    }
    const { sql } = this.state.storage;
    sql.exec("CREATE TABLE IF NOT EXISTS large (fill BLOB)");
    for (let fill = Number(searchParams.get("fill")); fill > 0; fill--) {
      sql.exec("INSERT INTO large VALUES (randomblob(1000000))");
    }
    if (what) this.say(what);
    const all = [...this.state.storage.sql.exec("SELECT what FROM said ORDER BY id")];
    return new Response(JSON.stringify([this.state.id.toString(), all.map((row) => row.what).join()]));
  }
}
"#;

/// The node, its public address and its internal one.
async fn node(root: &Path) -> (Child, String, String) {
    node_with(root, "node", "bucket", &[]).await
}

async fn node_with(
    root: &Path,
    name: &str,
    durability: &str,
    env: &[(&str, &str)],
) -> (Child, String, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args([
            "--listen",
            "127.0.0.1:0",
            "--internal-listen",
            "127.0.0.1:0",
        ])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join(name))
        .env("CELLD_NODE", name)
        .env("CELLD_DURABILITY", durability)
        .env("RUST_LOG", "warn")
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
    let mut public = None;
    while let Some(line) = lines.next_line().await.unwrap() {
        let address = |rest: &str| rest.split_whitespace().next().unwrap().to_owned();
        if let Some(rest) = line.strip_prefix("celld listening on ") {
            public = Some(address(rest));
        }
        if let Some(rest) = line.strip_prefix("celld internal listening on ") {
            return (child, public.unwrap(), address(rest));
        }
    }
    panic!("the node exited before listening");
}

async fn deploy(root: &Path) -> celld::bucket::Bucket {
    std::fs::write(
        root.join("wrangler.json"),
        r#"{
          "name":"rooms", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01", "compatibility_flags":["enable_ctx_exports"],
          "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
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
/// One for all tests. A new client asks macOS for its certificates, up to a second each time
/// beside other tests, and an alarm of a test does not wait.
static HTTP: std::sync::LazyLock<reqwest::Client> = std::sync::LazyLock::new(|| {
    let client = reqwest::Client::builder().tls_built_in_root_certs(false);
    client.build().unwrap()
});

async fn said(address: &str, say: &str) -> (String, String) {
    let body = HTTP
        .get(format!("http://{address}/{say}"))
        .send()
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
    let answer = HTTP.post(url).send().await.unwrap();
    assert!(
        answer.status().is_success(),
        "{}",
        answer.text().await.unwrap()
    );
}

#[test]
fn a_cell_goes_back_to_a_transaction_and_returns() {
    RUNTIME.block_on(async {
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
        // The answer names the object that it wrote, and where the cell is now.
        let epoch = format!("cells/{scope}/ltx/e{}/", back.now.epoch);
        assert_eq!(
            keys(&bucket, &epoch).await,
            std::slice::from_ref(&back.snapshot)
        );
        let end = format!("{:016x}.ltx", back.now.txid);
        assert!(back.snapshot.ends_with(&end), "{}", back.snapshot);
        assert_eq!(said(&address, "").await.0, "a,b");
        assert_eq!(said(&address, "?say=d").await.0, "a,b,d");

        evict(&internal, &scope, "?release").await;
        restore(&bucket, &scope, back.before).await.unwrap();
        assert_eq!(said(&address, "").await.0, "a,b,c");
    });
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

/// The keys of the bucket below `prefix`.
async fn keys(bucket: &celld::bucket::Bucket, prefix: &str) -> Vec<String> {
    use futures_util::StreamExt as _;
    let objects = bucket.store.list(None);
    let keys = objects.map(|object| object.unwrap().location.to_string());
    let keys: Vec<String> = keys.collect().await;
    keys.into_iter()
        .filter(|key| key.starts_with(prefix))
        .collect()
}

/// The end of `epoch` in the bucket.
async fn end(bucket: &celld::bucket::Bucket, scope: &str, epoch: u64) -> Point {
    let keys = keys(bucket, &format!("cells/{scope}/ltx/e{epoch}/")).await;
    let ends = keys.iter().map(|key| {
        let (_, max) = key.trim_end_matches(".ltx").rsplit_once('-').unwrap();
        u64::from_str_radix(max, 16).unwrap()
    });
    let txid = ends.max().unwrap();
    Point { epoch, txid }
}

/// A node that took over a cell in its first second, or whose view of the fleet
/// failed, loaded the whole database into its memory, whatever its size.
#[test]
fn a_new_node_pages_a_large_cell_that_it_opens_at_once() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let bucket = deploy(root).await;
        let (first, address, _) = node(root).await;
        let (_, scope) = said(&address, "?say=a").await;
        stop(first).await;

        rusqlite::Connection::open(root.join("objects.sqlite3"))
            .unwrap()
            .execute_batch(
                "DELETE FROM objects WHERE key = 'fleet/capacity-v1.json';
                 CREATE TRIGGER refuse BEFORE INSERT ON objects
                 WHEN NEW.key = 'fleet/capacity-v1.json'
                 BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
            )
            .unwrap();
        // Every database is above this limit.
        let env = [("CELLD_LTX_PAGED_MIN_MB", "0")];
        let (_second, address, _) = node_with(root, "second", "bucket", &env).await;
        assert_eq!(said(&address, "?say=b").await.0, "a,b");
        assert!(is_paged(&bucket, &scope, 2).await);
    });
}

/// Whether `epoch` goes on from the transaction where the last one ended. The
/// epoch of a clone opens with a snapshot.
async fn is_paged(bucket: &celld::bucket::Bucket, stream: &str, epoch: u64) -> bool {
    let keys = keys(bucket, &format!("cells/{stream}/ltx/e{epoch}/")).await;
    assert!(!keys.is_empty(), "{stream} has no epoch {epoch}");
    !keys.iter().any(|key| key.contains("/0000000000000001-"))
}

async fn stop(mut node: Child) {
    let pid = node.id().unwrap().to_string();
    let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(kill.unwrap().success());
    node.wait().await.unwrap();
}

/// The database of a facet was always loaded whole. The object of this one stays
/// below the limit.
#[test]
fn a_large_facet_is_paged_in() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let bucket = deploy(root).await;
        let (first, address, _) = node(root).await;
        let (_, scope) = said(&address, "facet?say=a&fill=3").await;
        said(&address, "facet?name=doomed&say=a&fill=3").await;
        stop(first).await;

        // The file keeps its holes, so whoever does not know of them reads one.
        let env = [
            ("CELLD_LTX_PAGED_MIN_MB", "1"),
            ("CELLD_LTX_HYDRATE_MBPS", "0"),
        ];
        let (mut second, address, internal) = node_with(root, "second", "bucket", &env).await;
        assert_eq!(said(&address, "facet?say=b").await.0, "a,b");
        assert_eq!(said(&address, "facet?name=new&say=a").await.0, "a");
        assert_eq!(said(&address, "facet?name=doomed&say=b").await.0, "a,b");
        let doomed = "facet?name=doomed&delete&say=c";
        assert_eq!(said(&address, doomed).await.0, "c");
        assert_eq!(said(&address, "?say=a").await.0, "a");
        let facet = keys(&bucket, &format!("cells/{scope}/")).await;
        let stream = (facet.iter())
            .filter_map(|key| key.strip_prefix("cells/")?.split_once("/ltx/e2/"))
            .map(|(stream, _)| stream.to_string());
        let streams: std::collections::BTreeSet<String> = stream.collect();
        let mut paged = Vec::new();
        for stream in &streams {
            if is_paged(&bucket, stream, 2).await {
                paged.push(stream);
            }
        }
        assert_eq!(
            (streams.len(), paged.len()),
            (4, 1),
            "{streams:?} {paged:?}"
        );

        // A reload in place keeps the files, and this facet has only a part.
        let url = format!("http://{internal}/shutdown?handoff=preserve");
        let answer = HTTP.post(url).send().await.unwrap();
        assert!(answer.status().is_success());
        second.wait().await.unwrap();
        let (_second, address, _) = node_with(root, "second", "bucket", &env).await;
        assert_eq!(said(&address, "facet?say=c").await.0, "a,b,c");
        assert_eq!(said(&address, "facet?name=new").await.0, "a");
        assert_eq!(said(&address, "facet?name=doomed").await.0, "c");
        assert_eq!(said(&address, "").await.0, "a");
    });
}

/// A database above 4 MiB goes on with the chain of its last epoch, and its files do not
/// say where that began. A clean reload that kept the epoch of the object locked such a
/// facet out: it had no file, and the bucket had that epoch already. The other objects of
/// the node resume, although one could not.
#[test]
fn a_clean_reload_opens_the_facets_that_went_on_with_a_chain() {
    RUNTIME.block_on(async {
        for (large_root, large_facet) in [(false, true), (true, false), (true, true)] {
            let root = tempfile::tempdir().unwrap();
            let root = root.path();
            deploy(root).await;
            let (mut first, mut address, mut internal) = node(root).await;
            let size = |large| if large { "&fill=6" } else { "" };
            let (_, scope) = said(&address, &format!("?say=a{}", size(large_root))).await;
            said(&address, &format!("facet?say=a{}", size(large_facet))).await;
            said(&address, "facet?name=small&say=a").await;
            said(&address, "?room=other&say=a").await;
            let all = ["?", "facet?", "facet?name=small&", "?room=other&"];
            let mut rows = "a".to_string();
            for turn in 1..=3 {
                // Asleep, awake, and then the reload.
                evict(&internal, &scope, "").await;
                rows += &format!(",b{turn}");
                for path in all {
                    let (now, _) = said(&address, &format!("{path}say=b{turn}")).await;
                    assert_eq!(now, rows, "{path} {large_root} {large_facet}");
                }
                let url = format!("http://{internal}/shutdown?handoff=preserve");
                let answer = HTTP.post(url).send().await.unwrap();
                assert!(answer.status().is_success());
                first.wait().await.unwrap();
                let certificate = root.join("node/.clean-reload.json");
                assert!(certificate.exists(), "{large_root} {large_facet}");
                let left = root.join("node").read_dir().unwrap().filter(|entry| {
                    let cell = entry.as_ref().unwrap().path().join("ltx");
                    let mut epochs = cell.read_dir().into_iter().flatten();
                    epochs.any(|epoch| epoch.unwrap().path().join("db.sqlite").exists())
                });
                assert_eq!(left.count(), 1, "the other object keeps its file");
                (first, address, internal) = node(root).await;
                rows += &format!(",c{turn}");
                for path in all {
                    let (now, _) = said(&address, &format!("{path}say=c{turn}")).await;
                    assert_eq!(now, rows, "{path} {large_root} {large_facet}");
                }
            }
        }
    });
}

/// The databases of the facets have histories of their own, and nothing says
/// which of their transactions belong to one of the object.
#[test]
fn a_cell_with_facets_is_not_restored_in_part() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket = deploy(root.path()).await;
        let (_node, address, internal) = node(root.path()).await;
        let (_, scope) = said(&address, "?say=a").await;
        said(&address, "facet?say=a").await;
        let before = end(&bucket, &scope, 1).await;
        said(&address, "?say=b").await;
        said(&address, "facet?say=b").await;
        evict(&internal, &scope, "?release").await;

        let refused = restore(&bucket, &scope, before).await.unwrap_err();
        let refused = refused.to_string();
        assert!(
            refused.contains("facet") && refused.contains("nothing is changed"),
            "{refused}"
        );
        assert_eq!(said(&address, "").await.0, "a,b");
        assert_eq!(said(&address, "facet").await.0, "a,b");

        // The operator can say that the parts still fit.
        evict(&internal, &scope, "?release").await;
        let done = restore_with(&bucket, &scope, before, true).await.unwrap();
        assert!(done.facets_left);
        assert_eq!(said(&address, "").await.0, "a");
        assert_eq!(said(&address, "facet").await.0, "a,b");
    });
}

/// The database of an object holds its alarm. An object whose alarm rang after
/// the point has no entry in the bucket's index any more, so the alarm rings
/// again when a request opens the object.
#[test]
fn a_restored_alarm_rings_once_the_cell_is_open() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket = deploy(root.path()).await;
        let (_node, address, internal) = node(root.path()).await;
        let (_, scope) = said(&address, "?say=a&alarm=1500").await;
        let armed = end(&bucket, &scope, 1).await;
        let rings = async |rows: &str| {
            for _ in 0..100 {
                if said(&address, "").await.0 == rows {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            panic!("no {rows}: {}", said(&address, "").await.0);
        };
        rings("a,rang").await;
        said(&address, "?say=b").await;
        evict(&internal, &scope, "?release").await;
        restore(&bucket, &scope, armed).await.unwrap();
        rings("a,rang").await;
    });
}

/// A cell gives its record up although its alarm is near, and nobody asks for it then. The
/// alarm rings once: on this node, and on another one if this node is gone.
#[test]
fn a_released_cell_rings_its_near_alarm_once() {
    RUNTIME.block_on(async {
        for dies in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let bucket = deploy(root.path()).await;
            let (mut child, mut address, internal) = node(root.path()).await;
            let (_, scope) = said(&address, "?say=a&alarm=5000").await;
            let armed = std::time::Instant::now();
            let owner = async || {
                let key = format!("cells/{scope}/own.json");
                let (record, _) = bucket.get(&key).await.unwrap().unwrap();
                let record: serde_json::Value = serde_json::from_slice(&record).unwrap();
                (
                    record["node"].as_str().unwrap().to_owned(),
                    record["epoch"].as_u64(),
                )
            };
            let asked = armed.elapsed();
            evict(&internal, &scope, "?release").await;
            let evicted = armed.elapsed();
            while owner().await != (String::new(), Some(1)) {
                let now = armed.elapsed();
                assert!(
                    now.as_secs() < 4,
                    "asked after {asked:?}, evicted after {evicted:?}, not released after {now:?}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            let mut other = None;
            if dies {
                child.kill().await.unwrap();
                let (child, public, _) = node_with(root.path(), "other", "bucket", &[]).await;
                address = public;
                other = Some(child);
            }
            // Only the alarm opens it. Another node can start it a little ahead.
            let begun = std::time::Instant::now();
            while owner().await.1 == Some(1) {
                assert!(begun.elapsed().as_secs() < 30, "nobody wakes the cell");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            let rest = std::time::Duration::from_secs(7).saturating_sub(armed.elapsed());
            tokio::time::sleep(rest).await;
            assert_eq!(said(&address, "").await.0, "a,rang", "it dies: {dies}");
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            assert_eq!(said(&address, "").await.0, "a,rang", "it dies: {dies}");
            drop(other);
        }
    });
}

#[test]
fn a_d1_database_goes_back() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket = deploy(root.path()).await;
        let (_node, address, internal) = node(root.path()).await;
        said(&address, "d1?say=a").await;
        let keys = keys(&bucket, "cells/__D1Database:").await;
        let scope = keys[0].split('/').nth(1).unwrap().to_owned();
        let before = end(&bucket, &scope, 1).await;
        assert_eq!(said(&address, "d1?say=b").await.0, "a,b");
        evict(&internal, &scope, "?release").await;
        restore(&bucket, &scope, before).await.unwrap();
        assert_eq!(said(&address, "d1?say=c").await.0, "a,c");
    });
}

/// The first owner dies with its log open. The log has rows of the epochs
/// before the restore, and the other node recovers it after the restore.
#[test]
fn the_log_of_a_dead_owner_does_not_reach_a_restored_cell() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket = deploy(root.path()).await;
        let (mut dead, first, first_internal) = node_with(root.path(), "first", "fleet", &[]).await;
        let (_second, second, second_internal) =
            node_with(root.path(), "second", "fleet", &[]).await;
        let bundles = async || keys(&bucket, "log/first/").await.len();
        let mut scope = String::new();
        for _ in 0..200 {
            scope = said(&first, "?say=a").await.1;
            if bundles().await > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(bundles().await > 0, "the rows of the cell are in the log");
        let kept = said(&first, "").await.0;
        evict(&first_internal, &scope, "?release").await;
        // The node answers before it writes the record.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let point = end(&bucket, &scope, 1).await;
        said(&first, "?say=late").await;
        let refused = restore(&bucket, &scope, point).await.unwrap_err();
        assert!(
            refused.to_string().contains("node first has"),
            "{refused:?}"
        );
        evict(&first_internal, &scope, "?release").await;
        restore(&bucket, &scope, point).await.unwrap();

        dead.kill().await.unwrap();
        let both = format!("{kept},b");
        assert_eq!(said(&second, "?say=b").await.0, both);
        for _ in 0..600 {
            let record = bucket.get("nodes/first.json").await.unwrap().unwrap().0;
            if String::from_utf8_lossy(&record).contains("sealed") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let record = bucket.get("nodes/first.json").await.unwrap().unwrap().0;
        assert!(String::from_utf8_lossy(&record).contains("sealed"));
        evict(&second_internal, &scope, "?release").await;
        assert_eq!(said(&second, "").await.0, both);
    });
}

#[test]
fn a_cell_that_is_not_there() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket = celld::dev::open_local_bucket(&root.path().join("objects.sqlite3")).unwrap();
        let point = Point { epoch: 1, txid: 1 };
        let refused = restore(&bucket, "Room:ab", point).await.unwrap_err();
        assert!(refused.to_string().contains("there is no cell"));
    });
}
