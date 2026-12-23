//! The WAL-reset bug of SQLite 3.7.0 to 3.51.2 (<https://sqlite.org/wal.html>,
//! section 11). Every resident cell has the two connections it needs: the
//! application writes on one, and the replicator checkpoints on another.
//!
//! A checkpoint reads the WAL header and then compares it with the count of
//! frames already copied. If a commit restarts the WAL between the two, an
//! affected SQLite records the length of the old WAL as copied for the new
//! one. The next checkpoint skips those frames, and the restart after it
//! discards them. The commits were acknowledged and nothing reports an error.
//!
//! The window is a few instructions wide, so the test opens it: SQLite calls
//! `xUnfetch` inside it when the header changed since the connection last
//! looked. The SQLite under test is unmodified.

use rusqlite::{ffi, Connection};
use std::cell::RefCell;
use std::os::raw::{c_int, c_void};
use std::path::Path;

type Commit = Box<dyn FnOnce()>;
type Unfetch =
    unsafe extern "C" fn(*mut ffi::sqlite3_file, ffi::sqlite3_int64, *mut c_void) -> c_int;

thread_local! {
    static IN_THE_WINDOW: RefCell<Option<Commit>> = const { RefCell::new(None) };
    static BASE_UNFETCH: RefCell<Option<Unfetch>> = const { RefCell::new(None) };
}

unsafe extern "C" fn unfetch(
    file: *mut ffi::sqlite3_file,
    offset: ffi::sqlite3_int64,
    page: *mut c_void,
) -> c_int {
    if let Some(commit) = IN_THE_WINDOW.with(|slot| slot.borrow_mut().take()) {
        commit();
    }
    let base = BASE_UNFETCH.with(|slot| *slot.borrow());
    base.expect("the base method")(file, offset, page)
}

/// Replaces `xUnfetch` on the open database file of `connection`.
fn hook_unfetch(connection: &Connection) {
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: the connection is open, and FILE_POINTER hands out its main
    // file, which lives as long as the connection. The leaked method table
    // outlives it.
    unsafe {
        let rc = ffi::sqlite3_file_control(
            connection.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            (&mut file as *mut *mut ffi::sqlite3_file).cast(),
        );
        assert_eq!(rc, ffi::SQLITE_OK);
        let mut methods = std::ptr::read((*file).pMethods);
        assert!(methods.iVersion >= 3, "the VFS calls xUnfetch");
        BASE_UNFETCH.with(|slot| *slot.borrow_mut() = methods.xUnfetch);
        methods.xUnfetch = Some(unfetch);
        (*file).pMethods = Box::leak(Box::new(methods));
    }
}

fn open(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection
        .pragma_update(None, "journal_mode", "WAL")
        .unwrap();
    connection
        .pragma_update(None, "wal_autocheckpoint", 0)
        .unwrap();
    connection
}

/// Returns the frames in the WAL and the frames copied to the database.
fn checkpoint(connection: &Connection, mode: &str) -> (i64, i64) {
    connection
        .query_row(&format!("PRAGMA wal_checkpoint({mode})"), [], |row| {
            Ok((row.get(1)?, row.get(2)?))
        })
        .unwrap()
}

const ROWS: i64 = 60;

fn write(connection: &Connection, generation: i64, rows: std::ops::Range<i64>) {
    for id in rows {
        connection
            .execute(
                "INSERT OR REPLACE INTO t (id, generation, filler) VALUES (?1, ?2, zeroblob(3000))",
                [id, generation],
            )
            .unwrap();
    }
}

#[test]
fn a_commit_that_restarts_the_wal_during_a_checkpoint_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let application = open(&path);
    let replicator = open(&path);
    application
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, generation INTEGER, filler BLOB)")
        .unwrap();
    replicator
        .query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0))
        .unwrap();
    hook_unfetch(&replicator);

    // The first checkpoint is complete, so the next commit restarts the WAL.
    write(&application, 1, 0..ROWS);
    let (frames, copied) = checkpoint(&application, "PASSIVE");
    assert_eq!(frames, copied);

    // That commit lands in the window of the second checkpoint.
    let application = std::rc::Rc::new(application);
    let writer = application.clone();
    IN_THE_WINDOW.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || write(&writer, 2, 0..1)));
    });
    checkpoint(&replicator, "PASSIVE");
    assert!(
        IN_THE_WINDOW.with(|slot| slot.borrow().is_none()),
        "the commit ran inside the checkpoint"
    );

    // The new WAL grows past the length of the old one, and a third
    // checkpoint empties it.
    write(&application, 2, 1..2 * ROWS);
    checkpoint(&application, "TRUNCATE");
    drop(application);
    drop(replicator);

    // As the next activation opens it.
    let reopened = open(&path);
    let check: String = reopened
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    let kept: i64 = reopened
        .query_row("SELECT count(*) FROM t WHERE generation = 2", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!((check.as_str(), kept), ("ok", 2 * ROWS));
}
