// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! For a checkpoint the replicator needs the write lock, and has to let go of the read
//! lock that keeps the WAL from starting over. When the object has the write lock for
//! longer than the replicator waits, the checkpoint is given up. Without the read lock
//! the object can have committed meanwhile, moved the whole WAL into the database, and
//! begun it anew: a capture that goes on from there leaves these pages out, and a restore
//! has old ones in their place, without an error.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use celld_ltx::internal::db::{
    checkpoint_passive_with_unlocked_hook, read_lock_held, release_read_lock,
};
use celld_ltx::ltx::{self, Header};
use celld_ltx::{CheckpointMode, Db, TXID};
use rusqlite::Connection;

const PAGE: usize = 4096;

struct Fixture {
    directory: tempfile::TempDir,
    db: Db,
}

/// The connection of an object. It has the settings of SQLite, as in a node: a commit
/// that leaves 1000 frames in the WAL moves them into the database.
fn object(path: &Path) -> Connection {
    let object = Connection::open(path).unwrap();
    object.busy_timeout(Duration::from_secs(60)).unwrap();
    object
}

impl Fixture {
    /// A database of 6 MB whose rows are all captured, with the thresholds of celld.
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut db = Db::open(directory.path().join("db.sqlite")).unwrap();
        db.min_checkpoint_page_n = 128;
        db.truncate_page_n = 128;
        let mut fixture = Self { directory, db };
        object(&fixture.path())
            .execute_batch(
                "CREATE TABLE kept(id INTEGER PRIMARY KEY, value BLOB);
                 WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 1500)
                 INSERT INTO kept SELECT id, randomblob(4000) FROM n;",
            )
            .unwrap();
        fixture.db.sync().unwrap();
        fixture
    }

    fn path(&self) -> PathBuf {
        self.directory.path().join("db.sqlite")
    }

    fn wal_salts(&self) -> Vec<u8> {
        let wal = std::fs::read(self.directory.path().join("db.sqlite-wal")).unwrap();
        wal[16..24].to_vec()
    }

    /// Write what a restore of the captures gives, and compare it with the database.
    fn check(mut self) {
        self.db.sync().unwrap();
        let mut pages = BTreeMap::new();
        for txid in 1..=self.db.pos().unwrap().txid.0 {
            let file = self.db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
            pages.extend(ltx::decode_file_pages(&file).unwrap());
            let commit = Header::parse(&file).unwrap().commit;
            pages.retain(|page, _| *page <= commit);
        }
        // The last connection moves the WAL into the file and removes it.
        let path = self.path();
        self.db.close().unwrap();
        drop(object(&path));
        let source = std::fs::read(&path).unwrap();
        assert!(!path.with_extension("sqlite-wal").exists());
        let other: Vec<u32> = (source.chunks(PAGE).zip(1..))
            .filter(|(page, number)| pages.get(number).map(Vec::as_slice) != Some(*page))
            .map(|(_, number)| number)
            .collect();
        let restored = self.directory.path().join("restored.sqlite");
        let image: Vec<u8> = pages.into_values().flatten().collect();
        assert_eq!(image.len(), source.len());
        std::fs::write(&restored, image).unwrap();
        let checked: String = Connection::open(&restored)
            .unwrap()
            .query_row("PRAGMA integrity_check(3)", [], |row| row.get(0))
            .unwrap();
        assert!(
            other.is_empty() && checked == "ok",
            "{} of {} pages of the restore are old: {checked}",
            other.len(),
            source.len() / PAGE
        );
    }
}

/// The changes of every page are in the database file by the end of the first commit, and
/// the second transaction writes over the WAL that had them.
#[test]
fn a_checkpoint_that_is_given_up_loses_no_page() {
    let mut fixture = Fixture::new();
    let object = Arc::new(Mutex::new(object(&fixture.path())));
    // The last capture ends behind the frames of the second transaction below. So its
    // last frame is still there, and tells of no other WAL.
    let rows = "UPDATE kept SET value = randomblob(4000) WHERE id <= 40;";
    object.lock().unwrap().execute_batch(rows).unwrap();
    fixture.db.sync().unwrap();
    let before = fixture.wal_salts();
    let writer = object.clone();
    checkpoint_passive_with_unlocked_hook(
        &mut fixture.db,
        Box::new(move || {
            let writer = writer.lock().unwrap();
            writer
                .execute_batch(
                    "UPDATE kept SET value = randomblob(4000);
                     BEGIN IMMEDIATE;
                     UPDATE kept SET value = randomblob(4000) WHERE id = 1;",
                )
                .unwrap();
        }),
    )
    .expect_err("the object has the write lock");
    object.lock().unwrap().execute_batch("COMMIT").unwrap();
    drop(object);
    assert_eq!(
        fixture.wal_salts(),
        before,
        "the read lock keeps the WAL from starting over"
    );
    fixture.check();
}

/// The same with the locks of SQLite alone. The first transaction runs when the
/// replicator begins its checkpoint, and the second one follows at once.
#[test]
fn a_checkpoint_beside_two_transactions_loses_no_page() {
    beside_two_transactions(CheckpointMode::Passive);
}

/// A forced checkpoint has no read lock while it waits. SQLite has taken the lock of the
/// checkpoints by then, so the one of the object moves nothing.
#[test]
fn a_forced_checkpoint_beside_two_transactions_loses_no_page() {
    beside_two_transactions(CheckpointMode::Truncate);
}

fn beside_two_transactions(mode: CheckpointMode) {
    let mut fixture = Fixture::new();
    let object = object(&fixture.path());
    let mut given_up = 0;
    for round in 1..=3 {
        object
            .execute_batch("UPDATE kept SET value = randomblob(4000) WHERE id <= 40;")
            .unwrap();
        fixture.db.sync().unwrap();
        object
            .execute_batch("BEGIN IMMEDIATE; UPDATE kept SET value = randomblob(4000);")
            .unwrap();
        std::thread::scope(|scope| {
            let checkpoint = scope.spawn(|| fixture.db.checkpoint(mode));
            // The replicator waits a second for the lock.
            std::thread::sleep(Duration::from_millis(200));
            object
                .execute_batch(&format!(
                    "COMMIT; BEGIN IMMEDIATE;
                     UPDATE kept SET value = randomblob(4000) WHERE id = {round};"
                ))
                .unwrap();
            // It can have the lock in between, and then there is nothing to lose.
            given_up += usize::from(checkpoint.join().unwrap().is_err());
        });
        // SQLite answers a forced one that it refuses, without an error.
        given_up += fixture.db.last_sync_timing().checkpoint_busy as usize;
        object.execute_batch("COMMIT").unwrap();
        fixture.db.sync().unwrap();
    }
    assert!(given_up > 0);
    drop(object);
    fixture.check();
}

/// A forced checkpoint that does not get the write lock goes on as a passive one, and
/// moves commits into the database that no capture has. When the transaction that held
/// the lock is rolled back, the WAL is whole in the database, and the next commit begins
/// it anew.
#[test]
fn a_forced_checkpoint_beside_a_rollback_loses_no_page() {
    for mode in [
        CheckpointMode::Truncate,
        CheckpointMode::Restart,
        CheckpointMode::Passive,
    ] {
        let mut fixture = Fixture::new();
        let object = object(&fixture.path());
        let rows = "UPDATE kept SET value = randomblob(4000) WHERE id <= 40;";
        object.execute_batch(rows).unwrap();
        fixture.db.sync().unwrap();
        object
            .execute_batch("BEGIN IMMEDIATE; UPDATE kept SET value = randomblob(4000);")
            .unwrap();
        std::thread::scope(|scope| {
            let checkpoint = scope.spawn(|| fixture.db.checkpoint(mode));
            std::thread::sleep(Duration::from_millis(200));
            object
                .execute_batch(
                    "COMMIT; BEGIN IMMEDIATE;
                     UPDATE kept SET value = randomblob(4000) WHERE id = 1;",
                )
                .unwrap();
            // It can have had the lock in between, and then there is nothing to lose.
            let _ = checkpoint.join().unwrap();
        });
        object
            .execute_batch("ROLLBACK; UPDATE kept SET value = randomblob(4000) WHERE id = 2;")
            .unwrap();
        drop(object);
        fixture.check();
    }
}

/// The WAL has outgrown the database, so the capture asks for a forced checkpoint, and a
/// long transaction has the write lock. The rows are captured all the same.
#[test]
fn a_checkpoint_that_has_to_wait_does_not_fail_the_capture() {
    let mut fixture = Fixture::new();
    let object = object(&fixture.path());
    // A cursor, so that no passive checkpoint can begin the WAL anew.
    let reader = Connection::open(fixture.path()).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM kept;")
        .unwrap();
    for _ in 0..2 {
        let rows = "UPDATE kept SET value = randomblob(4000);";
        object.execute_batch(rows).unwrap();
    }
    object
        .execute_batch("BEGIN IMMEDIATE; UPDATE kept SET value = randomblob(4000) WHERE id = 1;")
        .unwrap();
    for _ in 0..2 {
        fixture.db.sync().unwrap();
    }
    assert_eq!(fixture.db.last_sync_timing().checkpoint_busy, 1);
    assert!(fixture.db.captured_to_the_end().unwrap().is_some());
    object.execute_batch("COMMIT").unwrap();
    drop((object, reader));
    fixture.check();
}

/// A disk error can end a checkpoint without the read lock. The next sync takes it again,
/// and does not go on from a WAL that began meanwhile.
#[test]
fn a_read_lock_that_was_lost_loses_no_page() {
    let mut fixture = Fixture::new();
    let object = object(&fixture.path());
    let rows = "UPDATE kept SET value = randomblob(4000) WHERE id <= 40;";
    object.execute_batch(rows).unwrap();
    fixture.db.sync().unwrap();
    release_read_lock(&mut fixture.db).unwrap();
    let before = fixture.wal_salts();
    object
        .execute_batch(
            "UPDATE kept SET value = randomblob(4000);
             UPDATE kept SET value = randomblob(4000) WHERE id = 1;",
        )
        .unwrap();
    assert_ne!(fixture.wal_salts(), before, "the WAL has started over");
    fixture.db.sync().unwrap();
    assert!(read_lock_held(&fixture.db));
    // One image is enough.
    object.execute_batch(rows).unwrap();
    fixture.db.sync().unwrap();
    assert!(!fixture.db.last_sync_timing().snapshot);
    drop(object);
    fixture.check();
}

/// A read that stays open refuses the TRUNCATE that a long WAL asks for. No capture waits
/// for it, and not each one asks again. The WAL begins anew once the read has ended.
#[test]
fn a_capture_waits_for_no_reader() {
    let mut fixture = Fixture::new();
    let object = object(&fixture.path());
    let reader = Connection::open(fixture.path()).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM kept;")
        .unwrap();
    let write = |rows| {
        let rows = format!("UPDATE kept SET value = randomblob(4000) WHERE id <= {rows};");
        object.execute_batch(&rows).unwrap();
    };
    let wal = fixture.path().display().to_string() + "-wal";
    let wal_bytes = || std::fs::metadata(&wal).unwrap().len();
    for _ in 0..3 {
        write(1500);
        fixture.db.sync().unwrap();
    }
    let mut refused = 0;
    for _ in 0..20 {
        write(1);
        let began = std::time::Instant::now();
        fixture.db.sync().unwrap();
        let took = began.elapsed();
        assert!(took < Duration::from_millis(700), "{took:?}");
        refused += fixture.db.last_sync_timing().checkpoint_busy;
    }
    assert!(refused <= 1, "{refused} of 20 captures tried a TRUNCATE");

    reader.execute_batch("COMMIT").unwrap();
    let before = fixture.wal_salts();
    for _ in 0..3 {
        write(1);
        fixture.db.sync().unwrap();
    }
    assert_ne!(
        fixture.wal_salts(),
        before,
        "the WAL goes on after the read"
    );
    // SQLite keeps the length of the file and writes over it.
    let long = wal_bytes();
    write(1500);
    fixture.db.sync().unwrap();
    assert_eq!(wal_bytes(), long, "the WAL grows on after the read");
    drop((object, reader));
    fixture.check();
}
