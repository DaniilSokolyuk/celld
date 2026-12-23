// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected clock,
// filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The store of `celld dev`, one SQLite file that several processes write.

use std::path::Path;
use std::process::Command;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use celld::bucket::Bucket;
use celld::dev::open_local_bucket;

/// The library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

async fn read(bucket: &Bucket, key: &str) -> Option<String> {
    let object = bucket.get(key).await.unwrap();
    object.map(|(body, _)| String::from_utf8(body.to_vec()).unwrap())
}

/// SQLite deletes the log with the last connection that closes. A process that
/// opens the file at that moment can lose a write that was committed.
#[test]
fn nobody_deletes_the_log_of_an_open_store() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("objects.sqlite3");
        let bucket = open_local_bucket(&file).unwrap();
        bucket.put("a", b"1".to_vec()).await.unwrap();
        let log = root.path().join("objects.sqlite3-wal");
        assert!(log.exists(), "no call holds the file open");
        // Another program that reads the file closes it as SQLite does.
        let other = rusqlite::Connection::open(&file).unwrap();
        let sql = "SELECT count(*) FROM objects";
        let count: u64 = other.query_row(sql, [], |row| row.get(0)).unwrap();
        assert_eq!(count, 1);
        drop(other);
        assert!(log.exists(), "the other program closed as the last one");
    });
}

/// A store that is replaced or deleted while a process has it. Each call opens
/// the file by its name, and what is held for the old one is in nobody's way.
#[test]
fn a_replaced_store_is_the_one_that_is_read() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let live = root.path().join("live");
        let make = async |directory: &Path, value: &str| {
            std::fs::create_dir(directory).unwrap();
            let bucket = open_local_bucket(&directory.join("objects.sqlite3")).unwrap();
            bucket.put("a", value.as_bytes().to_vec()).await.unwrap();
            bucket
        };
        let bucket = make(&live, "old").await;
        let next = root.path().join("next");
        drop(make(&next, "new").await);
        std::fs::rename(&live, root.path().join("gone")).unwrap();
        // While there is no file, a call fails, and it does not make one.
        assert!(bucket.get("a").await.is_err());
        assert!(!live.exists());

        std::fs::rename(&next, &live).unwrap();
        assert_eq!(read(&bucket, "a").await.as_deref(), Some("new"));
        bucket.put("b", b"2".to_vec()).await.unwrap();
        // Letting the old file go has not touched the log of the new one.
        let another = open_local_bucket(&live.join("objects.sqlite3")).unwrap();
        assert_eq!(read(&another, "a").await.as_deref(), Some("new"));
        assert_eq!(read(&another, "b").await.as_deref(), Some("2"));
    });
}

const STORE: &str = "DEV_STORE_TEST_FILE";
const WRITERS: usize = 2;

/// Two processes write in turns and in pauses. Whatever a write has confirmed,
/// the next read finds.
#[test]
fn a_confirmed_write_of_two_processes_is_there() {
    if let Some(file) = std::env::var_os(STORE) {
        return RUNTIME.block_on(write_and_read(Path::new(&file)));
    }
    let root = tempfile::tempdir().unwrap();
    // More stores find a rare fault sooner than more time does.
    let writers: Vec<_> = (0..6 * WRITERS)
        .map(|index| {
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "a_confirmed_write_of_two_processes_is_there"])
                .env(STORE, root.path().join(format!("{}", index / WRITERS)))
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for writer in writers {
        let output = writer.wait_with_output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{text}");
    }
}

async fn write_and_read(file: &Path) {
    let bucket = open_local_bucket(file).unwrap();
    let until = Instant::now() + Duration::from_secs(20);
    let lane = async |lane: u32| {
        let key = format!("{}/{lane}", std::process::id());
        let mut written = 0_u32;
        while Instant::now() < until {
            for _ in 0..1 + written % 4 {
                written += 1;
                let value = written.to_string();
                bucket.put(&key, value.clone().into_bytes()).await.unwrap();
                assert_eq!(read(&bucket, &key).await, Some(value), "{key}");
            }
            tokio::time::sleep(Duration::from_millis(u64::from(written * 7 % 30))).await;
        }
    };
    tokio::join!(lane(0), lane(1));
}

/// The supervisor of `celld dev` and its node open a new store at once.
#[test]
fn a_new_store_opens_for_many_at_once() {
    let root = tempfile::tempdir().unwrap();
    for round in 0..200 {
        let file = root.path().join(round.to_string());
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    start.wait();
                    open_local_bucket(&file).unwrap();
                });
            }
        });
    }
}
