// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Commits that nobody has asked a proof for.
//!
//! An answer asks for the proof of what was written before it. Work after the
//! answer commits too, in `waitUntil()`, a timer or an alarm that still runs, and
//! nobody asks for that. SQLite tells the replicator of each commit here, and it
//! proves what waits for too long.
//!
//! The replicator also learns here how much is new since it last captured the cell.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use crate::asyncrt::mono_ms;

/// SQLite copies the WAL into the database by itself from this many pages on,
/// with a hook that this one replaces (`SQLITE_DEFAULT_WAL_AUTOCHECKPOINT`).
const AUTOCHECKPOINT_PAGES: std::ffi::c_int = 1000;

#[derive(Debug, Default)]
pub(crate) struct CommitSignal {
    /// When the first commit came that no proof was asked for since, on the monotonic
    /// clock, or 0.
    since_ms: AtomicU64,
    /// The pages that the connection had written to the WAL at its last commit, and those
    /// that a capture has. SQLite counts them for as long as the connection lives, and the
    /// numbers go around. The length of the WAL says less: a WAL that begins anew writes
    /// over the old one.
    written: AtomicU32,
    captured: AtomicU32,
}

impl CommitSignal {
    fn committed(&self, written: u32) {
        self.written.store(written, Ordering::SeqCst);
        if self.since_ms.load(Ordering::SeqCst) == 0 {
            let now_ms = mono_ms().max(1);
            let _ = self
                .since_ms
                .compare_exchange(0, now_ms, Ordering::SeqCst, Ordering::SeqCst);
        }
    }

    /// A capture that begins now has at least the pages up to this mark.
    pub(crate) fn mark(&self) -> u32 {
        self.written.load(Ordering::SeqCst)
    }

    /// The capture that began at `mark` has ended.
    pub(crate) fn captured(&self, mark: u32) {
        self.captured.store(mark, Ordering::SeqCst);
    }

    /// The pages that were committed since the last capture.
    pub(crate) fn new_pages(&self) -> u32 {
        let captured = self.captured.load(Ordering::SeqCst);
        self.written.load(Ordering::SeqCst).wrapping_sub(captured)
    }

    /// A proof is about to be asked for. The caller takes its ticket after this,
    /// so a commit in between is proven twice and never missed.
    pub(crate) fn asked(&self) {
        self.since_ms.store(0, Ordering::SeqCst);
    }

    /// Whether the first of these commits has waited for `limit_ms`.
    pub(crate) fn is_due(&self, now_ms: u64, limit_ms: u64) -> bool {
        let since = self.since_ms.load(Ordering::SeqCst);
        since != 0 && now_ms.saturating_sub(since) >= limit_ms
    }
}

/// The pages that this connection has written to the WAL. A rollback does not take them back.
///
/// # Safety
/// `database` is a live connection.
unsafe fn pages_written(database: *mut rusqlite::ffi::sqlite3) -> u32 {
    let (mut pages, mut most) = (0, 0);
    rusqlite::ffi::sqlite3_db_status(
        database,
        rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE,
        &mut pages,
        &mut most,
        0,
    );
    pages as u32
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
        let signal = unsafe { &*signal.cast::<CommitSignal>() };
        // SAFETY: SQLite passes its own live handle.
        signal.committed(unsafe { pages_written(database) });
        if pages >= AUTOCHECKPOINT_PAGES {
            // SAFETY: SQLite passes its own live handle and name. The hook that
            // this one replaces makes the same call and ignores its result too.
            unsafe { rusqlite::ffi::sqlite3_wal_checkpoint(database, name) };
        }
        rusqlite::ffi::SQLITE_OK
    }
    // SAFETY: the connection is live, and the signal outlives it.
    unsafe {
        let before = pages_written(connection.handle());
        signal.written.store(before, Ordering::SeqCst);
        signal.captured(before);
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
        crate::asyncrt::unit_test_runtime(); // The hook reads its clock.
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

    /// Neither the length of the WAL nor its growth says it: SQLite does not make the file
    /// shorter, and begins again at its start.
    #[test]
    fn the_new_pages_are_those_since_the_last_capture() {
        crate::asyncrt::unit_test_runtime(); // The hook reads its clock.
        let root = tempfile::tempdir().unwrap();
        let connection = rusqlite::Connection::open(root.path().join("cell.db")).unwrap();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        connection.execute_batch("CREATE TABLE t (b)").unwrap();
        let signal = Arc::new(CommitSignal::default());
        watch(&connection, &signal);
        assert_eq!(signal.new_pages(), 0);
        for _ in 0..3 {
            connection
                .execute_batch("INSERT INTO t VALUES (zeroblob(6000000))")
                .unwrap();
            assert!(signal.new_pages() > 1400, "{}", signal.new_pages());
            let mark = signal.mark();
            connection
                .execute_batch("INSERT INTO t VALUES (1)")
                .unwrap();
            signal.captured(mark);
            assert!((1..10).contains(&signal.new_pages()));
            signal.captured(signal.mark());
        }
    }
}
