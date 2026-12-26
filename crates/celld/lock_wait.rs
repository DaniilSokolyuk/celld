// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The wait of a write for the lock of the database, beside an open cursor.
//!
//! SQLite asks its busy handler only when the connection has no read open. An object
//! that writes in the body of a loop over `sql.exec()` has one, and its write failed at
//! once with "database is locked" whenever the replicator had the lock for a checkpoint.
//! SQLite refuses such a write before it does anything, so it can begin again.

use crate::storage::LOCK_WAIT;
use rusqlite::ffi;
use std::time::Duration;

const FIRST_PAUSE: Duration = Duration::from_micros(50);
const LONGEST_PAUSE: Duration = Duration::from_millis(10);

/// What a write says that is behind a commit of another connection. No wait helps it.
pub(crate) const BEHIND_A_COMMIT: &str = "database is locked: a cursor that was not read to \
     its end holds an older state of the database; read it to its end or close it";

/// Whether the statement that just failed waits for a lock that another connection has,
/// and SQLite did not wait for it.
///
/// # Safety
/// `database` is a live handle.
unsafe fn can_wait(database: *mut ffi::sqlite3) -> bool {
    let code = ffi::sqlite3_extended_errcode(database);
    code & 0xff == ffi::SQLITE_BUSY
        && code != ffi::SQLITE_BUSY_SNAPSHOT
        && ffi::sqlite3_txn_state(database, c"main".as_ptr()) == ffi::SQLITE_TXN_READ
}

fn until_done<T>(mut attempt: impl FnMut() -> T, again: impl Fn(&T) -> bool) -> T {
    let (mut waited, mut pause) = (Duration::ZERO, FIRST_PAUSE);
    loop {
        let result = attempt();
        if waited >= LOCK_WAIT || !again(&result) {
            return result;
        }
        std::thread::sleep(pause);
        waited += pause;
        pause = (pause * 2).min(LONGEST_PAUSE);
    }
}

/// `sqlite3_step`, which waits for the lock when it begins the statement.
///
/// # Safety
/// `statement` is a live statement.
pub(crate) unsafe fn step(statement: *mut ffi::sqlite3_stmt) -> i32 {
    let begins = ffi::sqlite3_stmt_busy(statement) == 0;
    until_done(
        || ffi::sqlite3_step(statement),
        |code| {
            begins && code & 0xff == ffi::SQLITE_BUSY && can_wait(ffi::sqlite3_db_handle(statement))
        },
    )
}

/// Run one statement of `connection` that waits for the lock. A statement after the
/// first one of `attempt` must not need the lock anew.
pub(crate) fn write<T>(
    connection: &rusqlite::Connection,
    attempt: impl FnMut() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    until_done(attempt, |result| {
        let busy = |error: &rusqlite::Error| {
            error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
        };
        // SAFETY: the handle belongs to this live connection.
        result.as_ref().is_err_and(busy) && unsafe { can_wait(connection.handle()) }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn pair() -> (tempfile::TempDir, Connection, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let connect = || {
            let connection = Connection::open(dir.path().join("db")).unwrap();
            connection.busy_timeout(LOCK_WAIT).unwrap();
            connection
        };
        let (object, replicator) = (connect(), connect());
        object
            .execute_batch(
                "PRAGMA journal_mode=WAL; CREATE TABLE t (n); INSERT INTO t VALUES (1), (2)",
            )
            .unwrap();
        (dir, object, replicator)
    }

    /// Each way to write, beside a cursor, while the replicator has the lock.
    #[test]
    fn a_write_beside_an_open_cursor_waits_for_the_lock() {
        let writes: [fn(&Connection) -> rusqlite::Result<usize>; 3] = [
            |c| write(c, || c.execute("INSERT INTO t VALUES (3)", [])),
            |c| write(c, || c.execute_batch("BEGIN IMMEDIATE; COMMIT")).map(|()| 1),
            |c| {
                let (sql, mut statement) = (c"INSERT INTO t VALUES (3)", std::ptr::null_mut());
                // SAFETY: the connection outlives the statement, which is finalized here.
                unsafe {
                    let (database, tail) = (c.handle(), std::ptr::null_mut());
                    ffi::sqlite3_prepare_v2(database, sql.as_ptr(), -1, &mut statement, tail);
                    assert_eq!(step(statement), ffi::SQLITE_DONE);
                    ffi::sqlite3_finalize(statement);
                }
                Ok(1)
            },
        ];
        for object_writes in writes {
            let (_dir, object, replicator) = pair();
            let mut cursor = object.prepare("SELECT n FROM t").unwrap();
            let mut rows = cursor.query([]).unwrap();
            rows.next().unwrap();
            replicator.execute_batch("BEGIN IMMEDIATE").unwrap();
            let release = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                replicator.execute_batch("ROLLBACK").unwrap();
            });
            assert_eq!(object_writes(&object), Ok(1));
            release.join().unwrap();
        }
    }

    #[test]
    fn a_write_behind_a_commit_does_not_wait() {
        let (_dir, object, replicator) = pair();
        let mut cursor = object.prepare("SELECT n FROM t").unwrap();
        let mut rows = cursor.query([]).unwrap();
        rows.next().unwrap();
        replicator.execute("INSERT INTO t VALUES (3)", []).unwrap();
        let mut attempts = 0;
        let refused = write(&object, || {
            attempts += 1;
            object.execute("INSERT INTO t VALUES (4)", [])
        });
        assert!(refused.is_err());
        assert_eq!(attempts, 1);
    }
}
