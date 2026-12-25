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
//!
//! A node that stops cuts the handlers that run too long, but between two turns
//! of an isolate, and a statement is within one. So a statement also ends when
//! the handlers have had their time. The isolate would else be busy until the
//! process exits, and the node would keep every object in it.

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
    static RUNNING: Cell<Option<Running>> = const { Cell::new(None) };
    /// What ended the last statement, if its time did.
    static ENDED: Cell<Option<End>> = const { Cell::new(None) };
}

/// The statement that runs.
#[derive(Clone, Copy)]
struct Running {
    statement: *mut sqlite3_stmt,
    deadline: Instant,
    /// How long it runs at least when the node stops.
    last: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Limit,
    Stop,
}

/// When the handlers of a node that stops have had their time.
static STOP: OnceLock<Instant> = OnceLock::new();

/// The node stops: a statement that runs at `at` ends then. One that began less than
/// [`last_statement`] before, or begins later, has that long.
pub fn stop_at(at: Instant) {
    let _ = STOP.set(at);
}

/// See [`stop_at`].
pub(crate) fn stop() -> Option<Instant> {
    STOP.get().copied()
}

/// Whether the handlers of a node that stops have had their time.
pub fn stops() -> bool {
    stop().is_some_and(|stop| Instant::now() >= stop)
}

pub(crate) fn last_statement() -> Duration {
    static LAST: OnceLock<Duration> = OnceLock::new();
    *LAST.get_or_init(|| {
        let ms = crate::env_vars::positive_or("CELLD_SQL_LAST_STATEMENT_MS", 1000)
            .expect("validated CELLD_SQL_LAST_STATEMENT_MS");
        Duration::from_millis(ms)
    })
}

impl Running {
    /// Whether its time is over, and why.
    fn over(&self, now: Instant, stop: Option<Instant>) -> Option<End> {
        if stop.is_some_and(|stop| now >= stop && now >= self.last) {
            return Some(End::Stop);
        }
        (now >= self.deadline).then_some(End::Limit)
    }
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
    let now = Instant::now();
    RUNNING.set(Some(Running {
        statement,
        // A statement is within a turn, which can have run for long.
        deadline: crate::js::turn_limit::deadline()
            .map_or(now + limit(), |turn| turn.min(now + limit())),
        last: now + last_statement(),
    }));
    ENDED.set(None);
    celld_ltx::sql_stack::forget();
    Limited(())
}

impl Drop for Limited {
    fn drop(&mut self) {
        RUNNING.set(None);
    }
}

/// SQLite asks once more when the statement has ended. Its writes are committed
/// by then, or are part of the open transaction, and an error would say that they
/// are not. Such a statement is no longer busy.
fn check() -> bool {
    crate::long_turn::passes();
    let over = RUNNING.get().and_then(|running| {
        let over = running.over(Instant::now(), stop())?;
        // SAFETY: the statement lives while its limit does, and this reads one
        // field of it.
        (unsafe { sqlite3_stmt_busy(running.statement) } != 0).then_some(over)
    });
    if over.is_some() {
        ENDED.set(over);
    }
    over.is_some()
}

pub(crate) fn install(connection: &mut Connection) -> rusqlite::Result<()> {
    connection.progress_handler(CHECK_INTERVAL, Some(check))
}

/// What to say of a statement that failed with this result code, if the limit
/// ended it, or the guard against too many statements inside each other. The text has
/// the mark of a cut if the stop of the node did.
pub(crate) fn failure(result_code: i32) -> Option<String> {
    if result_code & 0xff != rusqlite::ffi::SQLITE_INTERRUPT {
        return None;
    }
    if let Some(too_deep) = celld_ltx::sql_stack::refused() {
        return Some(too_deep.to_owned());
    }
    ENDED.get().map(|end| match end {
        End::Limit => format!(
            "SQL statement exceeded the time limit of {} ms and was interrupted",
            limit().as_millis()
        ),
        End::Stop => crate::engine_api::marked_as_cut(
            "the node stops and interrupted the SQL statement, whose writes are undone",
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::ffi;

    /// The time of the statement that runs is over.
    fn expire() {
        let now = Instant::now();
        RUNNING.set(RUNNING.get().map(|running| Running {
            deadline: now,
            ..running
        }));
    }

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
                expire();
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
                            assert_eq!(ENDED.get(), Some(End::Limit), "{at}");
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

    /// The stop ends what has run long enough, and lets a short statement end that began
    /// late. Whether the writes are kept is asked in [`check`], for both.
    #[test]
    fn a_stop_ends_a_statement_that_has_had_its_last_time() {
        let began = Instant::now();
        let at = |ms| began + Duration::from_millis(ms);
        let running = Running {
            statement: std::ptr::null_mut(),
            deadline: at(5000),
            last: at(1000),
        };
        for (now, stop, over) in [
            (4999, None, None),
            (5000, None, Some(End::Limit)),
            // It began long before the end of the handlers.
            (2999, Some(3000), None),
            (3000, Some(3000), Some(End::Stop)),
            // It began just before that or later.
            (999, Some(500), None),
            (1000, Some(500), Some(End::Stop)),
            // A stop does not make the limit longer.
            (5000, Some(6000), Some(End::Limit)),
        ] {
            assert_eq!(running.over(at(now), stop.map(at)), over, "{now} {stop:?}");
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
            expire();
            true
        };
        connection.commit_hook(Some(refuse)).unwrap();
        let code = run(&mut connection, "INSERT INTO kept VALUES (1)", u32::MAX);
        assert_eq!(code & 0xff, ffi::SQLITE_CONSTRAINT);
        connection.commit_hook(None::<fn() -> bool>).unwrap();
    }
}
