// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A snapshot of a database whose WAL ends in the frames of a transaction
//! that spilled its pages and then rolled back.

use celld_ltx::ltx::{self, Header};
use celld_ltx::wal::WalReader;
use celld_ltx::{Db, TXID, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE};
use rusqlite::Connection;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    app: Connection,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("db.sqlite");
        // `Db::open` puts the database in WAL mode with its control tables.
        Db::open(&path).unwrap().close().unwrap();
        let app = Connection::open(&path).unwrap();
        app.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        app.execute_batch("CREATE TABLE kept(value TEXT)").unwrap();
        Self {
            _directory: directory,
            path,
            app,
        }
    }

    fn insert(&self, value: &str) {
        self.app
            .execute("INSERT INTO kept VALUES (?1)", [value])
            .unwrap();
    }

    /// Moves every commit into the database file, so that the next
    /// transaction starts the WAL again from its header.
    fn backfill(&self) {
        let (busy, frames, backfilled): (i64, i64, i64) = self
            .app
            .query_row("PRAGMA wal_checkpoint(RESTART)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!((busy, frames), (0, backfilled));
    }

    fn roll_back_20_mb(&self) {
        self.app
            .execute_batch(
                "BEGIN;
                 CREATE TABLE import(value BLOB);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20)
                 INSERT INTO import SELECT randomblob(1048576) FROM n;
                 ROLLBACK;",
            )
            .unwrap();
        let (last_read, committed_end) = self.wal_ends();
        assert!(
            last_read > committed_end,
            "the rollback must leave spilled frames after the last commit"
        );
    }

    /// The offset of the last valid frame, and the end of the last commit.
    fn wal_ends(&self) -> (i64, i64) {
        let mut wal = self.path.clone().into_os_string();
        wal.push("-wal");
        let bytes = std::fs::read(wal).unwrap();
        let mut reader = WalReader::new(&bytes).unwrap();
        let (_, committed_end, _) = reader.page_map().unwrap();
        (reader.offset(), committed_end)
    }

    /// Takes a snapshot, checks its header and that it rebuilds the database.
    fn assert_snapshot(&self, db: &mut Db) {
        let mut bytes = Vec::new();
        db.snapshot_to_writer(&mut bytes).unwrap();

        let header = Header::parse(&bytes).unwrap();
        let frame_size = WAL_FRAME_HEADER_SIZE as i64 + i64::from(header.page_size);
        let expected = match self.wal_ends().1 {
            0 => (WAL_HEADER_SIZE as i64, 0),
            end => (end - frame_size, frame_size),
        };
        assert_eq!((header.wal_offset, header.wal_size), expected);

        let pages = ltx::decode_file_pages(&bytes).unwrap();
        self.assert_rebuilds("snapshot", pages.into_iter().collect());
    }

    /// Checks that the L0 files alone rebuild the database: a commit that a
    /// sync skipped is missing here, although a snapshot still contains it.
    fn assert_l0_chain(&self, db: &mut Db) {
        let mut pages = BTreeMap::new();
        for txid in 1..=db.pos().unwrap().txid.0 {
            let bytes = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
            pages.extend(ltx::decode_file_pages(&bytes).unwrap());
            let commit = Header::parse(&bytes).unwrap().commit;
            pages.retain(|page, _| *page <= commit);
        }
        self.assert_rebuilds("l0", pages);
    }

    fn assert_rebuilds(&self, name: &str, pages: BTreeMap<u32, Vec<u8>>) {
        let path = self.path.with_extension(name);
        let image: Vec<u8> = pages.into_values().flatten().collect();
        std::fs::write(&path, image).unwrap();
        assert_eq!(contents(&path), contents(&self.path), "{name}");
    }
}

fn contents(path: &Path) -> (String, Vec<String>, Vec<String>) {
    let db = Connection::open(path).unwrap();
    let list = |sql: &str| {
        db.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<Vec<String>, _>>()
            .unwrap()
    };
    let integrity = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    (
        integrity,
        list("SELECT name FROM sqlite_schema ORDER BY name"),
        list("SELECT value FROM kept ORDER BY rowid"),
    )
}

#[test]
fn a_rollback_after_a_commit_does_not_break_the_snapshot() {
    let fixture = Fixture::new();
    let mut db = Db::open(&fixture.path).unwrap();
    fixture.insert("before");
    db.sync().unwrap();

    fixture.roll_back_20_mb();
    db.sync().unwrap();
    fixture.assert_snapshot(&mut db);

    fixture.insert("after");
    db.sync().unwrap();
    fixture.assert_snapshot(&mut db);
    fixture.assert_l0_chain(&mut db);
}

#[test]
fn a_wal_with_only_a_rollback_gives_a_snapshot_and_keeps_the_next_commit() {
    let fixture = Fixture::new();
    fixture.insert("before");
    fixture.backfill();
    fixture.roll_back_20_mb();
    assert_eq!(fixture.wal_ends().1, 0, "the WAL must hold no commit");

    let mut db = Db::open(&fixture.path).unwrap();
    db.sync().unwrap();
    fixture.assert_snapshot(&mut db);

    fixture.insert("after");
    db.sync().unwrap();
    fixture.assert_snapshot(&mut db);
    fixture.assert_l0_chain(&mut db);
}
