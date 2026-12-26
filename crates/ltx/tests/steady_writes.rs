// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A database that takes one small write after another, with the thresholds that
//! celld gives it. What leaves the node has to follow the writes and not the size
//! of the database.

use celld_ltx::ltx::{self, Header};
use celld_ltx::{CheckpointMode, Db, TXID};
use rusqlite::Connection;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// `DEFAULT_TRUNCATE_PAGES` of celld.
const PAGES: u32 = 128;
const PAGE: u64 = 4096;
const VALUE: usize = 4000;

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    db: Db,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("db.sqlite");
        let mut db = Db::open(&path).unwrap();
        db.min_checkpoint_page_n = PAGES;
        db.truncate_page_n = PAGES;
        app(&path)
            .execute_batch("CREATE TABLE kept(id INTEGER PRIMARY KEY, value BLOB)")
            .unwrap();
        Self {
            _directory: directory,
            path,
            db,
        }
    }

    fn wal_bytes(&self) -> u64 {
        let mut wal = self.path.clone().into_os_string();
        wal.push("-wal");
        std::fs::metadata(wal).unwrap().len()
    }

    /// The bytes of all L0 files, which must rebuild the database.
    fn l0_bytes(&mut self) -> u64 {
        let (mut pages, mut bytes) = (BTreeMap::new(), 0);
        for txid in 1..=self.db.pos().unwrap().txid.0 {
            let file = self.db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
            bytes += file.len() as u64;
            pages.extend(ltx::decode_file_pages(&file).unwrap());
            let commit = Header::parse(&file).unwrap().commit;
            pages.retain(|page, _| *page <= commit);
        }
        let rebuilt = self.path.with_extension("rebuilt");
        let image: Vec<u8> = pages.into_values().flatten().collect();
        std::fs::write(&rebuilt, image).unwrap();
        assert_eq!(rows(&rebuilt), rows(&self.path));
        bytes
    }
}

fn app(path: &Path) -> Connection {
    let app = Connection::open(path).unwrap();
    app.busy_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    app
}

fn insert(app: &Connection) {
    app.execute("INSERT INTO kept(value) VALUES (randomblob(?1))", [VALUE])
        .unwrap();
}

fn rows(path: &Path) -> Vec<(i64, Vec<u8>)> {
    let db = Connection::open(path).unwrap();
    let integrity: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    let mut rows = db
        .prepare("SELECT id, value FROM kept ORDER BY id")
        .unwrap();
    let rows = rows
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

/// The database grows to 3 MiB. Each checkpoint of its WAL wrote an image of all of
/// it, so the images grew with the database, and all cells of a node that filled
/// their WALs at one pace sent theirs in the same second.
#[test]
fn steady_writes_ship_what_they_write() {
    let mut fixture = Fixture::new();
    let app = app(&fixture.path);
    let mut longest_wal = 0;
    for _ in 0..800 {
        insert(&app);
        fixture.db.sync().unwrap();
        longest_wal = longest_wal.max(fixture.wal_bytes());
    }
    let written = 800 * VALUE as u64;
    let shipped = fixture.l0_bytes();
    assert!(shipped < 3 * written, "{shipped} for {written}");
    // The WAL starts over at each checkpoint, without a truncation.
    let limit = 3 * u64::from(PAGES) * PAGE;
    assert!(longest_wal < limit, "{longest_wal}");
}

/// The object writes on its own connection and thread while the node captures and
/// checkpoints.
#[test]
fn writes_during_the_checkpoints_are_all_captured() {
    let mut fixture = Fixture::new();
    let path = fixture.path.clone();
    let writer = std::thread::spawn(move || {
        let app = app(&path);
        for _ in 0..3_000 {
            insert(&app);
        }
    });
    while !writer.is_finished() {
        fixture.db.sync().unwrap();
    }
    writer.join().unwrap();
    fixture.db.sync().unwrap();
    let written = 3_000 * VALUE as u64;
    let shipped = fixture.l0_bytes();
    assert!(shipped < 3 * written, "{shipped} for {written}");
}

/// A cursor that stays open keeps the WAL from starting over. It then grows, and
/// becomes short again when the cursor is gone.
#[test]
fn a_long_read_only_delays_the_end_of_the_wal() {
    let mut fixture = Fixture::new();
    let app = app(&fixture.path);
    insert(&app);
    fixture.db.sync().unwrap();
    let reader = Connection::open(&fixture.path).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM kept;")
        .unwrap();
    for _ in 0..200 {
        insert(&app);
        fixture.db.sync().unwrap();
    }
    assert!(fixture.wal_bytes() > 200 * PAGE);
    reader.execute_batch("COMMIT").unwrap();
    for _ in 0..300 {
        insert(&app);
        fixture.db.sync().unwrap();
    }
    let written = 500 * VALUE as u64;
    let shipped = fixture.l0_bytes();
    assert!(shipped < 3 * written, "{shipped} for {written}");
    let last = fixture.db.last_sync_timing();
    assert!(
        last.checkpoint_wal_frames < 2 * u64::from(PAGES),
        "{last:?}"
    );
}

/// An object writes on the connection on which it has a cursor open, and the cursor keeps
/// that connection at the state of the database that it began with. A commit of the node
/// in between refused every write of the object from then on.
#[test]
fn an_open_statement_of_the_application_stops_no_write() {
    // The cursor begins in a WAL with frames to move, or after all were moved.
    for moved in [false, true] {
        let mut fixture = Fixture::new();
        let app = app(&fixture.path);
        for _ in 0..3 {
            insert(&app);
        }
        fixture.db.sync().unwrap();
        if moved {
            fixture.db.checkpoint(CheckpointMode::Passive).unwrap();
        }
        let mut statement = app.prepare("SELECT id FROM kept ORDER BY id").unwrap();
        let mut cursor = statement.query([]).unwrap();
        assert!(cursor.next().unwrap().is_some());
        for _ in 0..600 {
            insert(&app);
            fixture.db.sync().unwrap();
        }
        // As in Cloudflare, the cursor sees what its own connection wrote meanwhile.
        let mut left = 0;
        while cursor.next().unwrap().is_some() {
            left += 1;
        }
        assert_eq!(left, 602);
        for _ in 0..300 {
            insert(&app);
            fixture.db.sync().unwrap();
        }
        fixture.l0_bytes();
        let last = fixture.db.last_sync_timing();
        assert!(
            last.checkpoint_wal_frames < 2 * u64::from(PAGES),
            "{last:?}"
        );
    }
}
