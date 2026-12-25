// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! How much memory the capture of a large transaction takes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use celld_ltx::Db;

struct Counted;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator as it came.
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Ordering::SeqCst) + layout.size();
        PEAK.fetch_max(held, Ordering::SeqCst);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::SeqCst);
        System.dealloc(pointer, layout);
    }
}

#[global_allocator]
static ALLOCATOR: Counted = Counted;

fn peak_of(what: &str, work: impl FnOnce()) {
    let peak = held_by(what, work);
    assert!(peak < 4 << 20, "{what}: {peak}");
}

fn held_by(what: &str, work: impl FnOnce()) -> usize {
    let before = HELD.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    work();
    let peak = PEAK.load(Ordering::SeqCst) - before;
    eprintln!("{what} held {peak} bytes");
    peak
}

/// The one test here, because the allocator counts for the whole process.
#[test]
fn the_memory_of_a_capture_does_not_follow_the_transaction() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    let mut db = Db::open(&path).unwrap();
    let app = rusqlite::Connection::open(&path).unwrap();
    app.execute_batch("PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (b BLOB);")
        .unwrap();
    db.sync().unwrap();
    let write = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
                 INSERT INTO t SELECT randomblob(16000) FROM n;";
    app.execute_batch(write).unwrap();
    // Past the threshold it also moves the WAL into the database.
    peak_of("a capture of 32 MB", || db.sync().unwrap());
    app.execute_batch("INSERT INTO t VALUES (randomblob(16000));")
        .unwrap();
    db.sync().unwrap();
    app.execute_batch(write).unwrap();
    db.sync().unwrap();
    db.close().unwrap();
    // The first capture after a start reads the last file back.
    let mut db = Db::open(&path).unwrap();
    app.execute_batch("INSERT INTO t VALUES (randomblob(16000));")
        .unwrap();
    peak_of("the first capture after a start", || db.sync().unwrap());

    // What it keeps for each page is what limits a transaction of some GB.
    let path = directory.path().join("small_pages.sqlite");
    let app = rusqlite::Connection::open(&path).unwrap();
    app.execute_batch("PRAGMA page_size = 512; CREATE TABLE t (b BLOB);")
        .unwrap();
    let mut db = Db::open(&path).unwrap();
    app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
    db.sync().unwrap();
    app.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
         INSERT INTO t SELECT randomblob(1000000) FROM n;",
    )
    .unwrap();
    let count = "PRAGMA page_count";
    let pages: usize = app.query_row(count, [], |row| row.get(0)).unwrap();
    let held = held_by("a capture of 100 MB in small pages", || db.sync().unwrap());
    eprintln!("{pages} pages, {} bytes for each", held / pages);
    assert!(held / pages < 60, "{held} bytes for {pages} pages");
}
