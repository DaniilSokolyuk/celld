// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The file of a closed database is used again as the end of the chain in the
//! bucket. That is right only if no commit came after the last capture: a page that
//! the chain lacks is never uploaded later, and no error tells.

use celld_ltx::{CheckpointMode, Db, TXID};
use rusqlite::Connection;

struct Fixture {
    db: Db,
    app: Connection,
    _directory: tempfile::TempDir,
}

fn start() -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    let db = Db::open(&path).unwrap();
    let app = Connection::open(&path).unwrap();
    app.execute_batch(
        "PRAGMA wal_autocheckpoint = 0;
         CREATE TABLE kept (id INTEGER PRIMARY KEY, value BLOB);",
    )
    .unwrap();
    Fixture {
        db,
        app,
        _directory: directory,
    }
}

fn insert(app: &Connection) {
    app.execute_batch("INSERT INTO kept (value) VALUES (randomblob(3000));")
        .unwrap();
}

/// The pages that the captured chain says the database has.
fn pages(fixture: &Fixture) -> u32 {
    let count = "PRAGMA page_count";
    fixture.app.query_row(count, [], |row| row.get(0)).unwrap()
}

#[test]
fn only_a_commit_after_the_last_capture_is_uncaptured() {
    let mut fixture = start();
    assert_eq!(fixture.db.captured_to_the_end().unwrap(), None);
    for _ in 0..20 {
        insert(&fixture.app);
        assert_eq!(fixture.db.captured_to_the_end().unwrap(), None);
        fixture.db.sync().unwrap();
        let end = (fixture.db.pos().unwrap().txid, pages(&fixture));
        assert_eq!(fixture.db.captured_to_the_end().unwrap(), Some(end));
        // The question changes no answer, and no later capture.
        assert_eq!(fixture.db.captured_to_the_end().unwrap(), Some(end));
    }
}

/// Pages of a transaction that was rolled back lie behind the last commit with the
/// salts of this WAL. They never reach the database.
#[test]
fn a_rolled_back_transaction_is_no_commit() {
    let mut fixture = start();
    for _ in 0..50 {
        insert(&fixture.app);
    }
    fixture.db.sync().unwrap();
    let end = fixture.db.captured_to_the_end().unwrap();
    assert!(end.is_some());
    let wal = fixture.db.wal_path();
    let before = std::fs::metadata(&wal).unwrap().len();
    fixture
        .app
        .execute_batch(
            "PRAGMA cache_size = 2;
             BEGIN; UPDATE kept SET value = randomblob(3000); ROLLBACK;",
        )
        .unwrap();
    assert!(
        std::fs::metadata(&wal).unwrap().len() > before,
        "it spilled"
    );
    assert_eq!(fixture.db.captured_to_the_end().unwrap(), end);
}

/// A checkpoint ends in a write to a control table. When the WAL could not start over,
/// no capture has seen that write.
#[test]
fn the_write_of_a_checkpoint_counts_until_it_is_captured() {
    let mut fixture = start();
    for _ in 0..50 {
        insert(&fixture.app);
    }
    fixture.db.sync().unwrap();
    let path = fixture.app.path().unwrap().to_string();
    let reader = Connection::open(path).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM kept;")
        .unwrap();
    insert(&fixture.app);
    fixture.db.checkpoint(CheckpointMode::Passive).unwrap();
    assert_eq!(fixture.db.captured_to_the_end().unwrap(), None);
    drop(reader);
    fixture.db.sync().unwrap();
    let (txid, _) = fixture.db.captured_to_the_end().unwrap().unwrap();
    assert_ne!(txid, TXID(0));
}

/// A connection of the application that commits after the last look and then closes
/// leaves a row in the file that the chain does not have.
#[test]
fn a_commit_during_the_close_is_no_end() {
    for late in [false, true] {
        let mut fixture = start();
        insert(&fixture.app);
        fixture.db.sync().unwrap();
        let expected = fixture.db.captured_to_the_end().unwrap();
        let Fixture { db, app, .. } = fixture;
        let (path, wal) = (app.path().unwrap().to_string(), db.wal_path());
        let end = celld_ltx::db::internal::close_at_the_end_with_hook(db, || {
            if late {
                insert(&app);
            }
            drop(app);
        });
        assert!(!wal.exists(), "the last connection removes the WAL");
        let file = Connection::open(path).unwrap();
        let rows = "SELECT count(*) FROM kept";
        let rows: i64 = file.query_row(rows, [], |row| row.get(0)).unwrap();
        assert_eq!(rows, 1 + i64::from(late));
        assert_eq!(end, expected.filter(|_| !late));
    }
}

#[test]
fn a_database_that_another_connection_has_open_is_no_end() {
    let mut fixture = start();
    insert(&fixture.app);
    fixture.db.sync().unwrap();
    let Fixture { db, app, .. } = fixture;
    assert_eq!(db.close_at_the_end().0, None);
    insert(&app);
}
