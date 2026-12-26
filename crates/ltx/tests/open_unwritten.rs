// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code.
#![allow(clippy::disallowed_methods)]

//! A database that the replica has already, and that is opened, read and closed, gets no
//! transaction. Any commit to it is one, whoever makes it.

use celld_ltx::db::{Continuation, Db};
use celld_ltx::ltx::{Header, HEADER_SIZE};
use celld_ltx::{LtxHost, TXID};
use rusqlite::Connection;
use std::path::{Path, PathBuf};

struct Cell {
    _root: tempfile::TempDir,
    path: PathBuf,
}

const GOES_ON: Continuation = Continuation {
    txid: TXID(8),
    commit: 100,
    source: 3,
};

impl Cell {
    /// A closed database with a few rows and the control tables, in WAL mode.
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("db.sqlite");
        let mut db = Db::open(&path).unwrap();
        let app = Connection::open(&path).unwrap();
        app.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v); INSERT INTO t (v) VALUES (1), (2);
             CREATE VIRTUAL TABLE words USING fts5(word); INSERT INTO words VALUES ('one');
             INSERT INTO words VALUES ('two');",
        )
        .unwrap();
        db.sync().unwrap();
        drop(app);
        db.close().unwrap();
        std::fs::remove_dir_all(Db::meta_path_for_path(&path)).unwrap();
        Self { _root: root, path }
    }

    fn open(&self, goes_on: Option<Continuation>) -> Db {
        Db::open_unwritten(&self.path, LtxHost::default(), None, goes_on).unwrap()
    }

    fn app(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }
}

fn rows(path: &Path) -> i64 {
    let app = Connection::open(path).unwrap();
    app.query_row("SELECT count(*) FROM t", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn an_open_and_a_read_are_no_transaction() {
    let cell = Cell::new();
    let before = std::fs::read(&cell.path).unwrap();
    for _ in 0..3 {
        let mut db = cell.open(None);
        let app = cell.app();
        app.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0))
            .unwrap();
        // The next ones write to a file of their own, or to nothing.
        app.execute_batch(
            "CREATE TEMP TABLE scratch (v); INSERT INTO scratch SELECT v FROM t;
             CREATE TABLE IF NOT EXISTS t (v); PRAGMA journal_mode = WAL; BEGIN; COMMIT;",
        )
        .unwrap();
        db.sync().unwrap();
        assert!(db.is_unwritten().unwrap());
        assert_eq!(db.pos().unwrap().txid, TXID(0));
        drop(app);
        let (end, closed) = db.close_at_the_end();
        closed.unwrap();
        assert_eq!(end.unwrap().0, TXID(0));
    }
    assert_eq!(std::fs::read(&cell.path).unwrap(), before);
}

#[test]
fn whatever_commits_is_a_transaction() {
    for sql in [
        "INSERT INTO t (v) VALUES (3)",
        "CREATE TABLE another (v)",
        "DROP TABLE t",
        "PRAGMA user_version = 7",
        "ANALYZE",
        "VACUUM",
        "INSERT INTO words(words) VALUES ('optimize')",
        "INSERT INTO words(words) VALUES ('rebuild')",
        "UPDATE t SET v = 5 WHERE id = 1",
    ] {
        for goes_on in [None, Some(GOES_ON)] {
            let cell = Cell::new();
            let mut db = cell.open(goes_on);
            let app = cell.app();
            app.execute_batch(sql).unwrap();
            db.sync().unwrap();
            assert!(!db.is_unwritten().unwrap(), "{sql}");
            let last = if goes_on.is_some() { 9 } else { 1 };
            assert_eq!(db.pos().unwrap().txid, TXID(last), "{sql}");
        }
    }
}

/// `PRAGMA optimize` writes only when it finds that it is worth it.
#[test]
fn an_optimize_that_writes_is_a_transaction() {
    let cell = Cell::new();
    let mut db = cell.open(None);
    let app = cell.app();
    app.execute_batch("PRAGMA optimize = 0x10002").unwrap();
    let wrote = app
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'sqlite_stat1'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        > 0;
    db.sync().unwrap();
    assert_eq!(db.is_unwritten().unwrap(), !wrote);
}

/// SQLite may not move a commit out of the WAL before a capture has seen it, neither by
/// a checkpoint of another connection nor when that one closes.
#[test]
fn a_commit_stays_in_sight() {
    for mode in ["PASSIVE", "FULL", "RESTART", "TRUNCATE"] {
        let cell = Cell::new();
        let mut db = cell.open(Some(GOES_ON));
        let app = cell.app();
        app.busy_timeout(std::time::Duration::ZERO).unwrap();
        app.execute("INSERT INTO t (v) VALUES (3)", []).unwrap();
        let _ = app.query_row(&format!("PRAGMA wal_checkpoint({mode})"), [], |_| Ok(()));
        app.execute("INSERT INTO t (v) VALUES (4)", []).unwrap();
        let _ = app.query_row(&format!("PRAGMA wal_checkpoint({mode})"), [], |_| Ok(()));
        drop(app);
        db.sync().unwrap();
        assert_eq!(db.pos().unwrap().txid, TXID(9), "{mode}");
    }
}

/// The marker names the chain below, and the changes follow it as a delta.
#[test]
fn the_first_commit_goes_on_after_a_marker() {
    let cell = Cell::new();
    let mut db = cell.open(Some(GOES_ON));
    let app = cell.app();
    app.execute("INSERT INTO t (v) VALUES (3)", []).unwrap();
    db.sync().unwrap();
    let row = |txid| db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
    let marker = Header::parse(&row(8)[..HEADER_SIZE]).unwrap();
    assert_eq!(
        (marker.node_id, marker.min_txid, marker.max_txid),
        (3, TXID(8), TXID(8))
    );
    let pages = std::fs::metadata(&cell.path).unwrap().len() / u64::from(db.page_size());
    assert!(pages > 3);
    assert!((row(9).len() as u64) < u64::from(db.page_size()) * pages / 2);
}

/// A large transaction spills into the WAL before it ends.
#[test]
fn a_transaction_that_was_rolled_back_is_none() {
    for goes_on in [None, Some(GOES_ON)] {
        let cell = Cell::new();
        let mut db = cell.open(goes_on);
        let app = cell.app();
        app.pragma_update(None, "cache_size", 2).unwrap();
        app.execute_batch("BEGIN").unwrap();
        for _ in 0..200 {
            app.execute("INSERT INTO t (v) VALUES (randomblob(4000))", [])
                .unwrap();
        }
        let mut wal = cell.path.clone().into_os_string();
        wal.push("-wal");
        assert!(std::fs::metadata(wal).unwrap().len() > 100_000);
        db.sync().unwrap();
        assert!(db.is_unwritten().unwrap());
        app.execute_batch("ROLLBACK").unwrap();
        db.sync().unwrap();
        assert!(db.is_unwritten().unwrap());
        // The close moves nothing into the file, so that is as it was.
        drop(app);
        let (end, closed) = db.close_at_the_end();
        closed.unwrap();
        assert_eq!(end.unwrap().0, TXID(0));
        let mut db = cell.open(goes_on);
        let app = cell.app();
        app.execute("INSERT INTO t (v) VALUES (3)", []).unwrap();
        db.sync().unwrap();
        assert!(!db.is_unwritten().unwrap());
        drop(app);
        db.close().unwrap();
        assert_eq!(rows(&cell.path), 3);
    }
}

/// A commit that comes while the database closes: the file is not what was opened.
#[test]
fn a_commit_during_the_close_is_no_untouched_file() {
    let cell = Cell::new();
    let mut db = cell.open(None);
    let app = cell.app();
    db.sync().unwrap();
    let end = celld_ltx::db::internal::close_at_the_end_with_hook(db, move || {
        app.execute("INSERT INTO t (v) VALUES (3)", []).unwrap();
    });
    assert_eq!(end, None);
}

/// With an earlier transaction in its directory the database is not as it was opened.
#[test]
fn a_database_with_a_position_opens_as_before() {
    let cell = Cell::new();
    let mut db = Db::open(&cell.path).unwrap();
    db.sync().unwrap();
    db.close().unwrap();
    let mut db = cell.open(Some(GOES_ON));
    assert!(!db.is_unwritten().unwrap());
    db.sync().unwrap();
    assert_eq!(db.pos().unwrap().txid, TXID(2));
}
