// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Commits that nobody has asked a proof for.
//!
//! An answer asks for the proof of what was written before it. Work after the
//! answer commits too, in `waitUntil()`, a timer or an alarm that still runs, and
//! nobody asks for that. SQLite tells the replicator of each commit here, and it
//! proves what waits for too long.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::asyncrt::mono_ms;

/// SQLite copies the WAL into the database by itself from this many pages on,
/// with a hook that this one replaces (`SQLITE_DEFAULT_WAL_AUTOCHECKPOINT`).
const AUTOCHECKPOINT_PAGES: std::ffi::c_int = 1000;

/// When the first commit came that no proof was asked for since, on the monotonic
/// clock, or 0.
#[derive(Debug, Default)]
pub(crate) struct CommitSignal(AtomicU64);

impl CommitSignal {
    fn committed(&self) {
        if self.0.load(Ordering::SeqCst) == 0 {
            let _ =
                self.0
                    .compare_exchange(0, mono_ms().max(1), Ordering::SeqCst, Ordering::SeqCst);
        }
    }

    /// A proof is about to be asked for. The caller takes its ticket after this,
    /// so a commit in between is proven twice and never missed.
    pub(crate) fn asked(&self) {
        self.0.store(0, Ordering::SeqCst);
    }

    /// Whether the first of these commits has waited for `limit_ms`.
    pub(crate) fn is_due(&self, now_ms: u64, limit_ms: u64) -> bool {
        let since = self.0.load(Ordering::SeqCst);
        since != 0 && now_ms.saturating_sub(since) >= limit_ms
    }
}

/// Tell `signal` of each commit on this connection. The caller keeps the signal
/// for as long as the connection is open.
pub(crate) fn watch(connection: &rusqlite::Connection, signal: &Arc<CommitSignal>) {
    /// SQLite calls this after the commit, when the WAL has it.
    unsafe extern "C" fn committed(
        signal: *mut std::ffi::c_void,
        database: *mut rusqlite::ffi::sqlite3,
        name: *const std::ffi::c_char,
        pages: std::ffi::c_int,
    ) -> std::ffi::c_int {
        // SAFETY: the signal outlives the connection, by the contract of `watch`.
        unsafe { &*signal.cast::<CommitSignal>() }.committed();
        if pages >= AUTOCHECKPOINT_PAGES {
            // SAFETY: SQLite passes its own live handle and name. The hook that
            // this one replaces makes the same call and ignores its result too.
            unsafe { rusqlite::ffi::sqlite3_wal_checkpoint(database, name) };
        }
        rusqlite::ffi::SQLITE_OK
    }
    // SAFETY: the connection is live, and the signal outlives it.
    unsafe {
        rusqlite::ffi::sqlite3_wal_hook(
            connection.handle(),
            Some(committed),
            Arc::as_ptr(signal).cast_mut().cast(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::disallowed_methods)] // Looks at the file from outside.
    fn each_commit_is_told_and_the_wal_is_still_copied() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cell.db");
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        let signal = Arc::new(CommitSignal::default());
        watch(&connection, &signal);
        let told = || signal.is_due(u64::MAX, 0);

        connection
            .execute_batch("BEGIN; CREATE TABLE t (b)")
            .unwrap();
        assert!(!told());
        connection.execute_batch("COMMIT").unwrap();
        assert!(told());
        signal.asked();
        assert!(!told());
        connection
            .execute_batch("BEGIN; INSERT INTO t VALUES (1); ROLLBACK; SELECT * FROM t")
            .unwrap();
        assert!(!told());

        // More than 1000 pages, which the hook of SQLite itself would copy.
        connection
            .execute_batch("INSERT INTO t VALUES (zeroblob(6000000))")
            .unwrap();
        assert!(told());
        assert!(std::fs::metadata(&path).unwrap().len() > 6_000_000);
    }
}
