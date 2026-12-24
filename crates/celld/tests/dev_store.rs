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

/// Every key of a listing by pages, one entry a page, as `bucket cells` walks.
async fn walk(bucket: &Bucket, prefix: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut token = None;
    loop {
        let page = bucket
            .common_prefixes_page(prefix, None, token, 1)
            .await
            .unwrap();
        found.extend(page.prefixes);
        token = page.page_token;
        if token.is_none() {
            return found;
        }
    }
}

async fn keys(bucket: &Bucket, prefix: &str) -> Vec<String> {
    let objects = bucket.list(prefix).await.unwrap();
    objects.iter().map(|o| o.location.to_string()).collect()
}

/// A node lists small prefixes from timers, and most of the store is the bodies
/// of assets. Here the pages of a big body are broken, so a listing that goes
/// through them fails.
#[test]
fn a_listing_does_not_read_the_bodies() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("objects.sqlite3");
        const BODY: usize = 1 << 20;
        let bucket = open_local_bucket(&file).unwrap();
        bucket.put("assets/big", vec![0xAB; BODY]).await.unwrap();
        bucket.put("nodes/a.json", b"{}".to_vec()).await.unwrap();
        drop(bucket);
        let store = rusqlite::Connection::open(&file).unwrap();
        let checkpoint = "PRAGMA wal_checkpoint(TRUNCATE)";
        store.query_row(checkpoint, [], |_| Ok(())).unwrap();
        drop(store);

        // An overflow page is the number of the next one and then the body.
        let mut bytes = std::fs::read(&file).unwrap();
        let size = usize::from(u16::from_be_bytes([bytes[16], bytes[17]]));
        let mut broken = 0;
        for page in bytes.chunks_mut(size) {
            if page[4..].iter().all(|byte| *byte == 0xAB) {
                page[..4].fill(0xFF);
                broken += 1;
            }
        }
        assert!(broken * size > BODY / 2, "{broken} pages of a body");
        std::fs::write(&file, bytes).unwrap();

        let bucket = open_local_bucket(&file).unwrap();
        assert!(bucket.get("assets/big").await.is_err(), "nothing is broken");
        assert_eq!(keys(&bucket, "nodes").await, ["nodes/a.json"]);
        assert_eq!(keys(&bucket, "").await, ["assets/big", "nodes/a.json"]);
        let sizes = bucket.list("assets").await.unwrap();
        assert_eq!(sizes[0].size, BODY as u64);
        let top = bucket.common_prefixes("").await.unwrap();
        assert_eq!(top, ["assets", "nodes"]);
        assert_eq!(walk(&bucket, "").await, ["assets", "nodes"]);
    });
}

/// A listing goes from its prefix to its end, and a page to its limit. A key
/// that no client can write makes every listing fail that comes by it.
#[test]
fn a_listing_reads_only_its_own_keys() {
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("objects.sqlite3");
        let bucket = open_local_bucket(&file).unwrap();
        for key in ["b/x/1", "b/x/2", "b/y", "b/z/1", "b0", "bb/1"] {
            bucket.put(key, b"1".to_vec()).await.unwrap();
        }
        let store = rusqlite::Connection::open(&file).unwrap();
        let bad = "INSERT INTO objects VALUES (?1, X'01', 1, 1, '[]')";
        for key in ["a//bad", "b/zz//bad", "c//bad"] {
            store.execute(bad, [key]).unwrap();
        }

        assert!(bucket.list("b").await.is_err(), "a bad key is no obstacle");
        assert_eq!(keys(&bucket, "b/x").await, ["b/x/1", "b/x/2"]);
        assert_eq!(keys(&bucket, "bb/").await, ["bb/1"]);
        assert!(keys(&bucket, "b/y").await.is_empty());
        assert!(keys(&bucket, "missing").await.is_empty());
        // Three entries come before the bad key, so two of them make a page.
        let page = bucket.common_prefixes_page("b/", None, None, 2);
        let page = page.await.unwrap();
        assert_eq!(page.prefixes, ["b/x"]);
        assert_eq!(page.page_token.as_deref(), Some("b/y"));

        store
            .execute("DELETE FROM objects WHERE key LIKE '%//%'", [])
            .unwrap();
        assert_eq!(walk(&bucket, "b/").await, ["b/x", "b/z"]);
        assert_eq!(walk(&bucket, "").await, ["b", "bb"]);
        let rest = bucket.common_prefixes_page("b/", Some("b/x"), None, 9);
        assert_eq!(rest.await.unwrap().prefixes, ["b/x", "b/z"]);
        // A page of R2 begins after a key, and a prefix there can be half a name.
        for key in ["r2/shop/p/1", "r2/shop/p/2", "r2/shop/p/3", "r2/shop/q"] {
            bucket.put(key, b"1".to_vec()).await.unwrap();
        }
        store.execute(bad, ["r2/shop/a//bad"]).unwrap();
        let page = bucket.list_page("r2/shop/p", Some("r2/shop/p/1"), 1, None);
        let page = page.await.unwrap();
        assert_eq!(page.objects[0].key, "r2/shop/p/2");
        assert_eq!(page.cursor.as_deref(), Some("r2/shop/p/2"));
    });
}
