// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// SQLite calls the check on the thread that steps the statement, outside the
// Actor execution domain, like `storage.rs`.
#![allow(clippy::disallowed_methods)]

//! How long one SQL statement of an application can run.
//!
//! The end of the handler budget ends JavaScript between two of its
//! instructions. A statement has none, so SQLite itself has to be asked. Its
//! progress handler reads a deadline that is set while a statement of the
//! application runs. The statements of celld have no limit.

use std::cell::Cell;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use rusqlite::ffi::{sqlite3_stmt, sqlite3_stmt_busy};
use rusqlite::Connection;

/// The instructions of SQLite's virtual machine between two checks. A check
/// reads one clock. An instruction can read a value of 2 MB, so the interval is
/// short. One that sorts, or builds an index, cannot be ended before it is done.
const CHECK_INTERVAL: std::ffi::c_int = 1_000;

thread_local! {
    /// The statement that runs, and when its time is over.
    static DEADLINE: Cell<Option<(*mut sqlite3_stmt, Instant)>> = const { Cell::new(None) };
    static EXPIRED: Cell<bool> = const { Cell::new(false) };
}

/// The handler budget, or less if `CELLD_SQL_STATEMENT_TIMEOUT_MS` says so.
fn limit() -> Duration {
    static LIMIT: OnceLock<Duration> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        let budget = crate::engine_api::handler_budget();
        crate::env_vars::positive("CELLD_SQL_STATEMENT_TIMEOUT_MS")
            .expect("validated CELLD_SQL_STATEMENT_TIMEOUT_MS")
            .map_or(budget, |ms| Duration::from_millis(ms).min(budget))
    })
}

/// The limit holds for the statement that runs until this is dropped.
pub(crate) struct Limited(());

/// Limit `statement`, which must live for as long as the result.
pub(crate) fn start(statement: *mut sqlite3_stmt) -> Limited {
    DEADLINE.set(Some((statement, Instant::now() + limit())));
    EXPIRED.set(false);
    Limited(())
}

impl Drop for Limited {
    fn drop(&mut self) {
        DEADLINE.set(None);
    }
}

/// SQLite asks once more when the statement has ended. Its writes are committed
/// by then, or are part of the open transaction, and an error would say that they
/// are not. Such a statement is no longer busy.
fn check() -> bool {
    crate::long_turn::passes();
    let expired = DEADLINE.get().is_some_and(|(statement, deadline)| {
        // SAFETY: the statement lives while its limit does, and this reads one
        // field of it.
        Instant::now() >= deadline && unsafe { sqlite3_stmt_busy(statement) } != 0
    });
    if expired {
        EXPIRED.set(true);
    }
    expired
}

pub(crate) fn install(connection: &mut Connection) -> rusqlite::Result<()> {
    connection.progress_handler(CHECK_INTERVAL, Some(check))
}

/// What to say of a statement that failed with this result code, if the limit
/// ended it.
pub(crate) fn failure(result_code: i32) -> Option<String> {
    (result_code & 0xff == rusqlite::ffi::SQLITE_INTERRUPT && EXPIRED.get()).then(|| {
        format!(
            "SQL statement exceeded the time limit of {} ms and was interrupted",
            limit().as_millis()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::ffi;

    /// Step `sql` to its end with a limit that is over at the check of this
    /// number. Returns the last result code.
    fn run(connection: &mut Connection, sql: &str, mut checks: u32) -> i32 {
        let sql = std::ffi::CString::new(sql).unwrap();
        let mut statement = std::ptr::null_mut();
        // SAFETY: the connection outlives the statement, which is finalized here.
        unsafe {
            let database = connection.handle();
            let tail = std::ptr::null_mut();
            let prepared =
                ffi::sqlite3_prepare_v2(database, sql.as_ptr(), -1, &mut statement, tail);
            assert_eq!(prepared, ffi::SQLITE_OK);
        }
        let ask = move || {
            checks = checks.saturating_sub(1);
            if checks == 0 {
                DEADLINE.set(
                    DEADLINE
                        .get()
                        .map(|(statement, _)| (statement, Instant::now())),
                );
            }
            check()
        };
        connection.progress_handler(1, Some(ask)).unwrap();
        let code = loop {
            let limited = start(statement);
            // SAFETY: as above.
            let code = unsafe { ffi::sqlite3_step(statement) };
            drop(limited);
            if code != ffi::SQLITE_ROW {
                break code;
            }
        };
        // SAFETY: as above.
        unsafe { ffi::sqlite3_finalize(statement) };
        connection
            .progress_handler(1, None::<fn() -> bool>)
            .unwrap();
        code
    }

    /// The caller of a statement that ran out of time runs it again.
    #[test]
    fn the_limit_never_reports_a_statement_whose_writes_are_kept() {
        for insert in [
            "INSERT INTO kept VALUES (1), (2)",
            "INSERT INTO kept VALUES (1), (2) RETURNING value",
        ] {
            for transaction in [false, true] {
                let (mut ended, mut finished) = (0, 0);
                for checks in 1.. {
                    let mut connection = Connection::open_in_memory().unwrap();
                    connection
                        .execute_batch("CREATE TABLE kept (value)")
                        .unwrap();
                    if transaction {
                        connection.execute_batch("BEGIN").unwrap();
                    }
                    let code = run(&mut connection, insert, checks);
                    // The application catches the error and goes on.
                    if !connection.is_autocommit() {
                        connection.execute_batch("COMMIT").unwrap();
                    }
                    let kept: i64 = connection
                        .query_row("SELECT count(*) FROM kept", [], |row| row.get(0))
                        .unwrap();
                    let at = format!("{insert}, transaction: {transaction}, check {checks}");
                    match code {
                        ffi::SQLITE_INTERRUPT => {
                            assert!(EXPIRED.get(), "{at}");
                            assert_eq!(kept, 0, "{at}");
                            ended += 1;
                        }
                        ffi::SQLITE_DONE => {
                            assert_eq!(kept, 2, "{at}");
                            finished += 1;
                        }
                        code => panic!("{code}: {at}"),
                    }
                    // The limit was over at each check of the statement by now.
                    if finished == 3 {
                        break;
                    }
                }
                assert!(ended > 5, "{insert}: {ended}");
            }
        }
    }

    /// A commit that fails says why, also when the time ends with it.
    #[test]
    fn a_commit_that_fails_keeps_its_own_error() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE kept (value)")
            .unwrap();
        let refuse = || {
            DEADLINE.set(
                DEADLINE
                    .get()
                    .map(|(statement, _)| (statement, Instant::now())),
            );
            true
        };
        connection.commit_hook(Some(refuse)).unwrap();
        let code = run(&mut connection, "INSERT INTO kept VALUES (1)", u32::MAX);
        assert_eq!(code & 0xff, ffi::SQLITE_CONSTRAINT);
        connection.commit_hook(None::<fn() -> bool>).unwrap();
    }
}
