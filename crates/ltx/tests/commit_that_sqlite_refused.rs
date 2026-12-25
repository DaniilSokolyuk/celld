// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! SQLite writes the frames of a commit into the WAL and then into its index, which
//! grows by 32 KiB with every 4096 frames. When the disk has no room for that, the
//! commit fails, and its frames stay in the file with their commit mark. The next
//! transaction writes over them, with the same salts.

use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, c_void};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

use celld_ltx::ltx::{self, Header};
use celld_ltx::{Db, TXID};
use rusqlite::{ffi, Connection, OpenFlags};

const PAGE: usize = 4096;

/// The index of the WAL cannot grow.
static FULL: AtomicBool = AtomicBool::new(false);
static UNIX: OnceLock<usize> = OnceLock::new();
static METHODS: OnceLock<(ffi::sqlite3_io_methods, ffi::sqlite3_io_methods)> = OnceLock::new();

unsafe extern "C" fn shm_map(
    file: *mut ffi::sqlite3_file,
    region: c_int,
    size: c_int,
    extend: c_int,
    out: *mut *mut c_void,
) -> c_int {
    if region > 0 && extend != 0 && FULL.load(Ordering::SeqCst) {
        return ffi::SQLITE_IOERR_SHMSIZE;
    }
    let original = METHODS.get().unwrap().0.xShmMap.unwrap();
    original(file, region, size, extend, out)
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
            ours.xShmMap = Some(shm_map);
            (original, ours)
        });
        (*file).pMethods = &methods.1;
    }
    result
}

/// The VFS of the system, with a disk that [`FULL`] fills.
fn vfs() -> &'static str {
    static NAME: &[u8] = b"small-disk\0";
    UNIX.get_or_init(|| unsafe {
        let unix = ffi::sqlite3_vfs_find(std::ptr::null());
        let mut ours = *unix;
        ours.pNext = std::ptr::null_mut();
        ours.zName = NAME.as_ptr() as *const c_char;
        ours.xOpen = Some(open);
        let ours = Box::leak(Box::new(ours));
        assert_eq!(ffi::sqlite3_vfs_register(ours, 0), ffi::SQLITE_OK);
        unix as usize
    });
    "small-disk"
}

fn object(path: &Path) -> Connection {
    let object = Connection::open_with_flags_and_vfs(path, OpenFlags::default(), vfs()).unwrap();
    object
        .execute_batch("PRAGMA synchronous = NORMAL; PRAGMA cache_size = -65536;")
        .unwrap();
    object
}

/// The pages that a restore of the captures gives and the database does not have.
fn wrong_pages(mut db: Db, object: Connection, path: &Path) -> Vec<u32> {
    let mut pages = BTreeMap::new();
    for txid in 1..=db.pos().unwrap().txid.0 {
        let file = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
        pages.extend(ltx::decode_file_pages(&file).unwrap());
        let commit = Header::parse(&file).unwrap().commit;
        pages.retain(|page, _| *page <= commit);
    }
    db.close().unwrap();
    drop(object);
    // The last connection has moved the WAL into the file.
    assert!(!path.with_extension("sqlite-wal").exists());
    let source = std::fs::read(path).unwrap();
    let last = (source.len() / PAGE) as u32;
    (1..=last.max(pages.keys().last().copied().unwrap_or(0)))
        .filter(|number| {
            let at = (*number as usize - 1) * PAGE;
            pages.get(number).map(Vec::as_slice) != source.get(at..at + PAGE)
        })
        .collect()
}

/// `after` rows change after the commit that failed, in transactions of their own.
fn run(after: i64, sync_between: bool) -> Vec<u32> {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    vfs();
    let mut db = Db::open_with_host_and_vfs(&path, Default::default(), vfs()).unwrap();
    let object = object(&path);
    object
        .execute_batch(
            "CREATE TABLE kept(id INTEGER PRIMARY KEY, value BLOB);
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 5000)
             INSERT INTO kept SELECT id, zeroblob(1) FROM n;",
        )
        .unwrap();
    db.sync().unwrap();

    FULL.store(true, Ordering::SeqCst);
    let failed = object.execute_batch("UPDATE kept SET value = randomblob(4000);");
    failed.expect_err("the index has no room");
    if sync_between {
        db.sync().unwrap();
    }
    FULL.store(false, Ordering::SeqCst);

    for id in 1..=after {
        let change = "UPDATE kept SET value = randomblob(4000) WHERE id = ?1";
        object.execute(change, [id]).unwrap();
        db.sync().unwrap();
    }
    wrong_pages(db, object, &path)
}

#[test]
fn a_commit_that_failed_is_no_part_of_the_copy() {
    let runs = [(0, true), (1, true), (3, true), (30, true), (3, false)];
    let wrong: Vec<_> = (runs.into_iter())
        .map(|(after, between)| (after, between, run(after, between).len()))
        .filter(|(.., pages)| *pages > 0)
        .collect();
    assert!(
        wrong.is_empty(),
        "(writes after it, captured before them, wrong pages): {wrong:?}"
    );
}
