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

use rusqlite::Connection;

/// The instructions of SQLite's virtual machine between two checks. A check
/// reads one clock. An instruction can read a value of 2 MB, so the interval is
/// short. One that sorts, or builds an index, cannot be ended before it is done.
const CHECK_INTERVAL: std::ffi::c_int = 1_000;

thread_local! {
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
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

pub(crate) fn start() -> Limited {
    DEADLINE.set(Some(Instant::now() + limit()));
    EXPIRED.set(false);
    Limited(())
}

impl Drop for Limited {
    fn drop(&mut self) {
        DEADLINE.set(None);
    }
}

fn check() -> bool {
    let expired = DEADLINE
        .get()
        .is_some_and(|deadline| Instant::now() >= deadline);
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
