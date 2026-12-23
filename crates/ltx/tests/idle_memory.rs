// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The memory that SQLite holds for the replicator of one idle cell. The test
//! is alone in its process, because the counter and the setting are global.

use celld_ltx::Db;
use rusqlite::ffi;

#[test]
fn an_idle_database_holds_no_unused_pages() {
    const DATABASES: i64 = 20;
    celld_ltx::db::disable_page_preallocation().unwrap();
    let directory = tempfile::tempdir().unwrap();
    // SAFETY: the function reads a counter.
    let used = || unsafe { ffi::sqlite3_memory_used() };
    // The first database also pays for what SQLite allocates once.
    let mut open = vec![Db::open(directory.path().join("first.db")).unwrap()];
    let before = used();
    for index in 0..DATABASES {
        let mut db = Db::open(directory.path().join(format!("{index}.db"))).unwrap();
        db.sync().unwrap();
        open.push(db);
    }
    let each = (used() - before) / DATABASES;
    assert!(each < 100 * 1024, "{each} bytes for each database");
}
