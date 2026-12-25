// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! SQLite takes a mutex of the whole process in the middle of a commit, between the two
//! headers of the wal-index, and again before it writes the header of a WAL that starts
//! over. Another thread holds that mutex while it opens or closes a database, so a
//! commit can stand still there for as long as the disk needs. A capture must neither
//! fail then nor take the whole database.

use std::cell::Cell;
use std::ffi::{c_char, c_int};
use std::path::Path;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use celld_ltx::internal::db::{checkpoint_passive_with_post_barrier_hook, sync_with_verify_hook};
use celld_ltx::Db;
use rusqlite::{ffi, Connection, OpenFlags};

type Stop = (u32, Sender<()>, Receiver<()>);

thread_local! {
    /// The barrier at which a commit of this thread stands still: it says so, and waits.
    static STOP: Cell<Option<Stop>> = const { Cell::new(None) };
}
static UNIX: OnceLock<usize> = OnceLock::new();
static METHODS: OnceLock<(ffi::sqlite3_io_methods, ffi::sqlite3_io_methods)> = OnceLock::new();

unsafe extern "C" fn shm_barrier(file: *mut ffi::sqlite3_file) {
    if let Some((left, reached, go_on)) = STOP.take() {
        if left == 0 {
            reached.send(()).unwrap();
            go_on.recv().unwrap();
        } else {
            STOP.set(Some((left - 1, reached, go_on)));
        }
    }
    METHODS.get().unwrap().0.xShmBarrier.unwrap()(file)
}

unsafe extern "C" fn open(
    _: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    let unix = *UNIX.get().unwrap() as *mut ffi::sqlite3_vfs;
    let result = (*unix).xOpen.unwrap()(unix, name, file, flags, out);
    if result == ffi::SQLITE_OK && flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
        let methods = METHODS.get_or_init(|| {
            let original = *(*file).pMethods;
            let mut ours = original;
            ours.xShmBarrier = Some(shm_barrier);
            (original, ours)
        });
        (*file).pMethods = &methods.1;
    }
    result
}

fn vfs() -> &'static str {
    static NAME: &[u8] = b"busy-process\0";
    UNIX.get_or_init(|| unsafe {
        let unix = ffi::sqlite3_vfs_find(std::ptr::null());
        let mut ours = *unix;
        ours.pNext = std::ptr::null_mut();
        ours.zName = NAME.as_ptr() as *const c_char;
        ours.xOpen = Some(open);
        assert_eq!(
            ffi::sqlite3_vfs_register(Box::leak(Box::new(ours)), 0),
            ffi::SQLITE_OK
        );
        unix as usize
    });
    "busy-process"
}

fn object(path: &Path) -> Connection {
    let object = Connection::open_with_flags_and_vfs(path, OpenFlags::default(), vfs()).unwrap();
    object.busy_timeout(Duration::from_secs(10)).unwrap();
    object
        .execute_batch("PRAGMA synchronous = NORMAL;")
        .unwrap();
    object
}

/// A commit stands still at its barrier number `barrier`, if it has so many, while a
/// capture runs. Returns whether it did.
fn capture_meanwhile(barrier: u32, starts_over: bool) -> bool {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    let mut db = Db::open_with_host_and_vfs(&path, Default::default(), vfs()).unwrap();
    object(&path)
        .execute_batch(
            "CREATE TABLE kept(id INTEGER PRIMARY KEY, value BLOB);
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 60)
             INSERT INTO kept SELECT id, randomblob(4000) FROM n;",
        )
        .unwrap();
    db.sync().unwrap();
    if starts_over {
        // A checkpoint moves the whole WAL into the database, and a transaction keeps
        // the write out that begins it anew. The next commit does that.
        let other = Arc::new(Mutex::new(object(&path)));
        let holds = other.clone();
        let hold = move || {
            let holds = holds.lock().unwrap();
            holds.execute_batch("BEGIN IMMEDIATE;").unwrap();
        };
        checkpoint_passive_with_post_barrier_hook(&mut db, Box::new(hold))
            .expect_err("the transaction has the write lock");
        other.lock().unwrap().execute_batch("ROLLBACK;").unwrap();
    }
    let (reached, stands) = channel();
    let (go_on, wait) = channel();
    let (stood, has_stood) = channel();
    let (committing, commits) = channel();
    // SQLite's own reads wait for such a commit. So it comes when the capture has made
    // them, and before it looks at the WAL.
    let between = move || {
        let commit = std::thread::spawn(move || {
            let object = object(&path);
            let read = "SELECT count(*) FROM kept;";
            object.execute_batch(read).unwrap();
            STOP.set(Some((barrier, reached, wait)));
            let change = "UPDATE kept SET value = randomblob(4000) WHERE id = 1;";
            object.execute_batch(change).unwrap();
            STOP.take();
        });
        stood.send(stands.recv().is_ok()).unwrap();
        committing.send(commit).unwrap();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            let _ = go_on.send(());
        });
    };
    let what = format!("barrier {barrier}, starts over: {starts_over}");
    sync_with_verify_hook(&mut db, between).unwrap_or_else(|error| panic!("{what}: {error}"));
    assert!(!db.last_sync_timing().snapshot, "{what}: an image");
    commits.recv().unwrap().join().unwrap();
    // And the commit is not lost.
    db.sync().unwrap();
    assert!(!db.last_sync_timing().snapshot, "{what}: an image after it");
    assert!(db.captured_to_the_end().unwrap().is_some());
    has_stood.recv().unwrap()
}

#[test]
fn a_capture_beside_a_commit_that_stands_still() {
    for starts_over in [false, true] {
        let stood = (0..40)
            .take_while(|barrier| capture_meanwhile(*barrier, starts_over))
            .count();
        eprintln!("starts over: {starts_over}, {stood} barriers");
        // A WAL that starts over takes more of them.
        assert!(
            (if starts_over { 4..40 } else { 2..4 }).contains(&stood),
            "{stood}"
        );
    }
}
