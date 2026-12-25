// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A loss of power can take the end of a WAL whose rows are captured: SQLite does not
//! sync it at each commit (`synchronous=NORMAL`), and a capture syncs its file. SQLite
//! then goes on from the last commit that is left, with the same salts, over the place
//! where the capture had ended. A node restores from the bucket after a crash and does
//! not open such a file, but the library must not make a damaged image of it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use celld_ltx::ltx::{self, Header};
use celld_ltx::{Db, TXID};
use rusqlite::Connection;

const PAGE: usize = 4096;
const FRAME: usize = PAGE + 24;

fn object(path: &Path) -> Connection {
    let object = Connection::open(path).unwrap();
    object
        .execute_batch("PRAGMA synchronous = NORMAL;")
        .unwrap();
    object
}

/// The files of a node as they are now, in another directory.
fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else if !entry.file_name().to_string_lossy().ends_with("-shm") {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

struct Node {
    directory: tempfile::TempDir,
}

impl Node {
    fn path(&self) -> PathBuf {
        self.directory.path().join("db.sqlite")
    }

    fn wal(&self) -> PathBuf {
        self.directory.path().join("db.sqlite-wal")
    }

    /// A database with `rows` captured transactions in its WAL behind the first
    /// capture, which has then lost the last `lost` frames of that WAL.
    fn after_a_power_loss(rows: usize, lost: usize) -> Self {
        let first = tempfile::tempdir().unwrap();
        let path = first.path().join("db.sqlite");
        let mut db = Db::open(&path).unwrap();
        let object = object(&path);
        object
            .execute_batch(
                "CREATE TABLE kept(id INTEGER PRIMARY KEY, value BLOB);
                 WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 50)
                 INSERT INTO kept SELECT id, randomblob(4000) FROM n;",
            )
            .unwrap();
        db.sync().unwrap();
        for id in 1..=rows {
            update(&object, id);
            db.sync().unwrap();
        }
        let node = Node {
            directory: tempfile::tempdir().unwrap(),
        };
        copy(first.path(), node.directory.path());
        let wal = std::fs::read(node.wal()).unwrap();
        let frames = (wal.len() - 32) / FRAME;
        std::fs::write(node.wal(), &wal[..32 + (frames - lost) * FRAME]).unwrap();
        node
    }

    /// What a restore of the captures gives is what the database has.
    fn check(self, db: Db, object: Connection) {
        let mut db = db;
        db.sync().unwrap();
        let mut pages = BTreeMap::new();
        for txid in 1..=db.pos().unwrap().txid.0 {
            let file = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
            pages.extend(ltx::decode_file_pages(&file).unwrap());
            let commit = Header::parse(&file).unwrap().commit;
            pages.retain(|page, _| *page <= commit);
        }
        drop(object);
        db.close().unwrap();
        let source = std::fs::read(self.path()).unwrap();
        let other: Vec<u32> = (source.chunks(PAGE).zip(1..))
            .filter(|(page, number)| pages.get(number).map(Vec::as_slice) != Some(*page))
            .map(|(_, number)| number)
            .collect();
        assert!(
            other.is_empty(),
            "pages {other:?} of {} are not those of the database",
            source.len() / PAGE
        );
    }
}

fn update(object: &Connection, id: usize) {
    object
        .execute(
            "UPDATE kept SET value = randomblob(4000) WHERE id = ?1",
            [id as i64],
        )
        .unwrap();
}

/// The node starts again, and the object writes past the end of the last capture
/// before the first capture of the new process.
fn go_on(rows: usize, lost: usize, writes: usize) {
    let node = Node::after_a_power_loss(rows, lost);
    let mut db = Db::open(node.path()).unwrap();
    let object = object(&node.path());
    for id in 20..20 + writes {
        update(&object, id);
    }
    db.sync().unwrap();
    node.check(db, object);
}

#[test]
fn a_wal_that_lost_its_end_and_went_on_past_it() {
    let mut wrong = Vec::new();
    for rows in [1, 4] {
        for lost in 1..=5 {
            for writes in [0, 1, 2, 3, 8] {
                let run = std::panic::catch_unwind(|| go_on(rows, lost, writes));
                if run.is_err() {
                    wrong.push((rows, lost, writes));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "(captured, lost frames, new writes): {wrong:?}"
    );
}
