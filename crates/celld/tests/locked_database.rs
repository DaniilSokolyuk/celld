// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The replicator holds the write lock of a database while it copies the end of the
//! WAL to a file and syncs it. On a disk that stalls this takes seconds. The object
//! has no other writer, so its write waits, and the application sees no error.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"locked", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
  fetch() {
    const { sql } = this.ctx.storage;
    sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT)");
    sql.exec("INSERT INTO kept VALUES ('row')");
    return new Response(String(sql.exec("SELECT count(*) AS n FROM kept").one().n));
  }
}
export default {
  fetch(request, env) { return env.ROOM.getByName("one").fetch(request); },
};
"#;

/// The databases below a directory.
fn databases(directory: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            databases(&path, found);
        } else if path.ends_with("db.sqlite") {
            found.push(path);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_waits_for_the_lock_of_the_replicator() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(dev.get("/").await, (200, "1".into()));
    let mut found = Vec::new();
    databases(dev.project.path(), &mut found);
    assert_eq!(found.len(), 1, "{found:?}");
    let database = found.remove(0);
    let (locked, wait) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let database = rusqlite::Connection::open(database).unwrap();
        database.busy_timeout(Duration::from_secs(10)).unwrap();
        database.execute_batch("BEGIN IMMEDIATE").unwrap();
        locked.send(()).unwrap();
        std::thread::sleep(Duration::from_secs(8));
        database.execute_batch("ROLLBACK").unwrap();
    });
    wait.recv().unwrap();
    let started = Instant::now();
    assert_eq!(dev.get("/").await, (200, "2".into()));
    assert!(started.elapsed() > Duration::from_secs(5));
    holder.join().unwrap();
}
