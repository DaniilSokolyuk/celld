// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The WAL of an object got long behind a reader. When the reader is gone, the replicator
//! ends that WAL. An object that opens a cursor at this moment must be able to write.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use celld_ltx::Db;
use rusqlite::Connection;

#[test]
fn a_cursor_that_opens_while_a_long_wal_ends_stops_no_write() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    let mut db = Db::open(&path).unwrap();
    db.min_checkpoint_page_n = 128;
    let connect = || {
        let connection = Connection::open(&path).unwrap();
        connection.busy_timeout(Duration::from_secs(20)).unwrap();
        connection
            .execute_batch("PRAGMA wal_autocheckpoint=0; PRAGMA synchronous=OFF; PRAGMA journal_size_limit=4194304;")
            .unwrap();
        connection
    };
    connect()
        .execute_batch(
            "CREATE TABLE small(n INTEGER PRIMARY KEY); INSERT INTO small VALUES (1), (2), (3);
             CREATE TABLE big(id INTEGER PRIMARY KEY, value BLOB);
             INSERT INTO big VALUES (1, NULL);",
        )
        .unwrap();
    db.sync().unwrap();
    let over = AtomicBool::new(false);
    let (tries, refused, long) = std::thread::scope(|scope| {
        let object = scope.spawn(|| {
            let object = connect();
            let (mut tries, mut refused) = (0, Vec::new());
            while !over.load(Ordering::Relaxed) {
                let mut statement = object.prepare_cached("SELECT n FROM small").unwrap();
                let mut cursor = statement.query([]).unwrap();
                cursor.next().unwrap();
                std::thread::sleep(Duration::from_micros(200));
                // SQLite does not wait for a lock beside an open read, so the caller does.
                let code = loop {
                    let write = object.execute("UPDATE big SET value = randomblob(100000)", []);
                    match write {
                        Ok(_) => break None,
                        Err(rusqlite::Error::SqliteFailure(failure, _)) => {
                            if failure.extended_code != rusqlite::ffi::SQLITE_BUSY {
                                break Some(failure.extended_code);
                            }
                            std::thread::sleep(Duration::from_micros(50));
                        }
                        Err(error) => panic!("{error}"),
                    }
                };
                tries += 1;
                refused.extend(code);
                drop(cursor);
                std::thread::sleep(Duration::from_micros(100));
            }
            (tries, refused)
        });
        let reader = connect();
        let began = Instant::now();
        let mut long = 0;
        while began.elapsed() < Duration::from_secs(5) {
            reader
                .execute_batch("BEGIN; SELECT count(*) FROM small;")
                .unwrap();
            let mut frames = 0;
            while frames < 1200 {
                db.sync().unwrap();
                std::thread::sleep(Duration::from_millis(1));
                frames = frames.max(db.last_sync_timing().checkpoint_wal_frames);
            }
            reader.execute_batch("COMMIT").unwrap();
            long += 1;
            for _ in 0..30 {
                db.sync().unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        over.store(true, Ordering::Relaxed);
        let (tries, refused) = object.join().unwrap();
        (tries, refused, long)
    });
    eprintln!(
        "{tries} writes, {long} long WALs, {} refused",
        refused.len()
    );
    assert_eq!(refused.first(), None, "{} of {tries}", refused.len());
    // It got long, and begins anew with the first writes that have no cursor beside them.
    let object = connect();
    for _ in 0..3 {
        object
            .execute("UPDATE big SET value = randomblob(600000)", [])
            .unwrap();
        db.sync().unwrap();
    }
    let wal = std::fs::metadata(path.with_extension("sqlite-wal")).unwrap();
    assert!(wal.len() <= 4 << 20, "{} bytes", wal.len());
}
