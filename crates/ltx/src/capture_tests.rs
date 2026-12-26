// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A capture writes the same bytes as when it held the whole WAL and every page.
//! [`same_as_whole`] looks at each capture of every unit test of this crate.
#![allow(clippy::disallowed_methods)]

use super::*;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

type Hook = Box<dyn FnOnce(&mut Db)>;

thread_local! {
    static COMPARED: Cell<usize> = const { Cell::new(0) };
    /// Another thread writes meanwhile.
    static BESIDE_A_WRITER: Cell<bool> = const { Cell::new(false) };
    static BEFORE: RefCell<Option<Hook>> = const { RefCell::new(None) };
    static BETWEEN: RefCell<Option<Hook>> = const { RefCell::new(None) };
    static IN_VERIFY: RefCell<Option<(&'static str, Hook)>> = const { RefCell::new(None) };
}

pub(super) fn in_verify(db: &mut Db, here: &str) {
    if let Some((_, hook)) = IN_VERIFY.with_borrow_mut(|hook| hook.take_if(|(at, _)| *at == here)) {
        hook(db);
    }
}

pub(super) fn before_the_first_pass(db: &mut Db) {
    if let Some(hook) = BEFORE.take() {
        hook(db);
    }
}

pub(super) fn between_the_passes(db: &mut Db) {
    if let Some(hook) = BETWEEN.take() {
        hook(db);
    }
}

/// The capture as it was: the WAL in memory, then its pages, then the file.
pub(super) fn same_as_whole(
    db: &Db,
    info: &SyncInfo,
    wal: &WalPages,
    header: &ltx::Header,
    path: &Path,
) {
    let mut bytes = std::fs::read(db.wal_path()).unwrap();
    // A writer can have gone on since the scan.
    bytes.truncate(wal.file_len as usize);
    if WalReader::new(&bytes).unwrap().salt() != wal.salts {
        // The WAL started over during this capture, and every frame that it needed
        // was still there. What it wrote is the state of the scan, which is gone.
        return;
    }
    if BESIDE_A_WRITER.get() && wal.end > 0 {
        // The next commit overwrites the frames of a transaction that was rolled
        // back, so there can be a commit now where the scan rightly saw none.
        bytes.truncate(wal.end as usize);
    }
    let mut reader = if info.offset == WAL_HEADER_SIZE as i64 {
        WalReader::new(&bytes).unwrap()
    } else {
        WalReader::new_with_offset(&bytes, info.offset, info.salt1, info.salt2).unwrap()
    };
    let (map, end, commit) = reader.page_map().unwrap();
    assert_eq!((end, commit), (wal.end, wal.commit));
    assert_eq!(reader.salt(), wal.salts);

    let lock = lock_pgno(db.page_size);
    let mut pgnos: Vec<u32> = if info.snapshotting {
        (1..=header.commit).collect()
    } else {
        let grown = (info.prev_commit + 1..=header.commit).filter(|pgno| !map.contains_key(pgno));
        map.keys().copied().chain(grown).collect()
    };
    pgnos.retain(|pgno| *pgno != lock);
    pgnos.sort_unstable();
    let pages: Vec<(u32, Vec<u8>)> = pgnos
        .into_iter()
        .map(|pgno| match map.get(&pgno) {
            Some(&offset) => {
                let from = offset as usize + WAL_FRAME_HEADER_SIZE;
                (pgno, bytes[from..from + db.page_size as usize].to_vec())
            }
            None => (pgno, db.read_db_page(pgno).unwrap()),
        })
        .collect();
    let whole = ltx::encode_file(header, &pages, 0).unwrap();
    assert!(std::fs::read(path).unwrap() == whole, "{}", path.display());
    COMPARED.set(COMPARED.get() + 1);
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % limit
    }
}

struct Fixture {
    directory: tempfile::TempDir,
    app: Connection,
    db: Option<Db>,
}

impl Fixture {
    fn new(page_size: u32) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("db.sqlite");
        let app = Connection::open(&path).unwrap();
        // A cache of a few pages, so that a large transaction spills into the WAL
        // before its end.
        app.execute_batch(&format!(
            "PRAGMA page_size = {page_size}; PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0; PRAGMA cache_size = 10;
             CREATE TABLE t (id INTEGER PRIMARY KEY, value BLOB);"
        ))
        .unwrap();
        let db = Some(Db::open(&path).unwrap());
        Self { directory, app, db }
    }

    fn db(&mut self) -> &mut Db {
        self.db.as_mut().unwrap()
    }

    fn reopen(&mut self) {
        self.db.take().unwrap().close().unwrap();
        self.db = Some(Db::open(self.directory.path().join("db.sqlite")).unwrap());
    }

    fn rows(connection: &Connection) -> Vec<(i64, Vec<u8>)> {
        let mut rows = connection
            .prepare("SELECT id, value FROM t ORDER BY id")
            .unwrap();
        let rows = rows.query_map([], |row| Ok((row.get(0)?, row.get(1)?)));
        rows.unwrap().map(|row| row.unwrap()).collect()
    }

    /// Everything that the captured files say is what the database has.
    fn check(&mut self) {
        self.db().sync().unwrap();
        let l0 = self.db().ltx_level_dir(0);
        let mut names: Vec<_> = std::fs::read_dir(l0)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        names.sort();
        let (mut image, mut commit, mut page_size) = (BTreeMap::new(), 0, 0);
        for name in names {
            let bytes = std::fs::read(name).unwrap();
            let file = ltx::decode_file(&bytes).unwrap();
            image.extend(ltx::decode_file_pages(&bytes).unwrap());
            (commit, page_size) = (file.header.commit, file.header.page_size);
            image.retain(|&pgno, _| pgno <= commit);
        }
        assert_eq!(image.len(), commit as usize);
        let copy = self.directory.path().join("copy.sqlite");
        std::fs::write(&copy, image.into_values().flatten().collect::<Vec<u8>>()).unwrap();
        assert!(page_size > 0);
        let copy = Connection::open(copy).unwrap();
        let sound: String = copy
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(sound, "ok");
        assert!(Self::rows(&copy) == Self::rows(&self.app));
    }
}

/// One history: commits of all sizes, transactions that spill and roll back, a
/// database that shrinks, checkpoints from both sides, and a process that starts
/// again.
fn history(seed: u64, page_size: u32, steps: usize) {
    let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut fixture = Fixture::new(page_size);
    for _ in 0..steps {
        let pages = |random: &mut Random, limit| (random.below(limit) + 1) * u64::from(page_size);
        match random.below(16) {
            0..=4 => {
                let size = pages(&mut random, 3);
                let sql = format!("INSERT INTO t (value) VALUES (randomblob({size}))");
                fixture.app.execute_batch(&sql).unwrap();
            }
            5 => {
                let size = pages(&mut random, 60);
                let sql = format!("INSERT INTO t (value) VALUES (randomblob({size}))");
                fixture.app.execute_batch(&sql).unwrap();
            }
            6 | 7 => {
                let size = pages(&mut random, 4);
                let part = random.below(5) + 1;
                let sql = format!("UPDATE t SET value = randomblob({size}) WHERE id % {part} = 0");
                fixture.app.execute_batch(&sql).unwrap();
            }
            8 => {
                let part = random.below(3) + 1;
                let sql = format!("DELETE FROM t WHERE id % {part} = 0");
                fixture.app.execute_batch(&sql).unwrap();
            }
            9 | 10 => {
                let size = pages(&mut random, 80);
                let sql = format!(
                    "BEGIN; INSERT INTO t (value) VALUES (randomblob({size})), (randomblob(99));
                     UPDATE t SET value = randomblob({page_size}) WHERE id % 2; ROLLBACK;"
                );
                fixture.app.execute_batch(&sql).unwrap();
            }
            11 => fixture.app.execute_batch("VACUUM").unwrap(),
            12 => {
                let modes = [
                    CheckpointMode::Passive,
                    CheckpointMode::Full,
                    CheckpointMode::Restart,
                    CheckpointMode::Truncate,
                ];
                let mode = modes[random.below(4) as usize];
                fixture.db().checkpoint(mode).unwrap();
            }
            13 => {
                // Another process does it, and the read lock may not let it.
                let mode = ["PASSIVE", "RESTART", "TRUNCATE"][random.below(3) as usize];
                let sql = format!("PRAGMA wal_checkpoint({mode})");
                fixture.app.busy_timeout(Duration::ZERO).unwrap();
                let _ = fixture.app.query_row(&sql, [], |_| Ok(()));
                fixture.app.busy_timeout(Duration::from_secs(5)).unwrap();
            }
            14 => fixture.reopen(),
            _ => fixture.db().sync().unwrap(),
        }
        if random.below(3) == 0 {
            fixture.db().sync().unwrap();
        }
    }
    fixture.check();
}

#[test]
fn random_histories_write_the_same_files_as_before() {
    COMPARED.set(0);
    for (page_size, seeds, steps) in [(512, 12, 90), (4096, 16, 90), (65536, 4, 40)] {
        for seed in 1..=seeds {
            history(seed + u64::from(page_size), page_size, steps);
        }
    }
    let compared = COMPARED.get();
    assert!(compared > 500, "{compared}");
}

/// Let another connection start the WAL over: every frame goes into the database,
/// and the next commits overwrite them.
fn start_the_wal_over(db: &mut Db, app: &Connection, value: &str) {
    db.release_read_lock().unwrap();
    app.query_row("PRAGMA wal_checkpoint(RESTART)", [], |_| Ok(()))
        .unwrap();
    app.execute_batch(value).unwrap();
    db.acquire_read_lock().unwrap();
}

#[test]
fn a_wal_that_starts_over_between_the_passes_is_captured_again() {
    for snapshot in [true, false] {
        for overwritten in [1, 40] {
            let mut fixture = Fixture::new(4096);
            if !snapshot {
                fixture.db().sync().unwrap();
            }
            fixture
                .app
                .execute_batch("INSERT INTO t (value) VALUES (randomblob(120000))")
                .unwrap();
            let other = Connection::open(fixture.directory.path().join("db.sqlite")).unwrap();
            other.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            let sql = format!(
                "UPDATE t SET value = randomblob({});",
                overwritten * 4096 - 200
            );
            BETWEEN.set(Some(Box::new(move |db| {
                start_the_wal_over(db, &other, &sql)
            })));
            COMPARED.set(0);
            fixture.db().sync().unwrap();
            assert!(BETWEEN.take().is_none());
            // With 40 pages a frame that the capture needs is gone, and the second
            // attempt has a WAL that stays.
            assert!(overwritten == 1 || COMPARED.get() >= 1);
            fixture.check();
        }
    }
}

/// Every frame is captured and in the database, so the next commit of the object begins
/// the WAL anew, and SQLite cuts the file. That is no reason for an image or an error.
#[test]
fn a_wal_that_is_cut_while_a_capture_verifies_it_costs_no_image() {
    for at in ["after the header", "after the size"] {
        let mut fixture = Fixture::new(4096);
        let app = Connection::open(fixture.directory.path().join("db.sqlite")).unwrap();
        app.execute_batch(
            "PRAGMA wal_autocheckpoint=0; PRAGMA journal_size_limit=20000;
             INSERT INTO t (value) VALUES (randomblob(120000));",
        )
        .unwrap();
        fixture.db().sync().unwrap();
        fixture.db().checkpoint(CheckpointMode::Passive).unwrap();
        let hook: Hook = Box::new(move |db| {
            app.execute_batch("INSERT INTO t (value) VALUES (randomblob(100))")
                .unwrap();
            assert!(db.wal_file_size().unwrap() < 30_000);
        });
        IN_VERIFY.set(Some((at, hook)));
        fixture.db().sync().unwrap();
        assert!(IN_VERIFY.take().is_none(), "{at}");
        let timing = fixture.db().last_sync_timing();
        assert_eq!(timing.wal_read_kind, 2, "{at}: from the header, no image");
        fixture.check();
    }
}

#[test]
fn a_page_that_changed_since_the_scan_is_not_encoded() {
    let mut fixture = Fixture::new(4096);
    fixture
        .app
        .execute_batch("INSERT INTO t (value) VALUES (randomblob(60000))")
        .unwrap();
    let path = fixture.db().wal_path();
    let mut file = fixture.db().host.open(&path).unwrap();
    let wal = WalPages::scan(&mut file, None, None, &|_| ())
        .unwrap()
        .unwrap();
    let pgnos = wal_page_numbers(4096, &wal, 0, wal.commit);
    let header = ltx::Header {
        version: ltx::VERSION,
        flags: ltx::HEADER_FLAG_NO_CHECKSUM,
        page_size: 4096,
        commit: wal.commit,
        min_txid: TXID(2),
        max_txid: TXID(2),
        ..Default::default()
    };
    let good = std::fs::read(&path).unwrap();
    let encode = |fixture: &mut Fixture, bytes: &[u8]| {
        std::fs::write(&path, bytes).unwrap();
        let mut file = fixture.db().host.open(&path).unwrap();
        let mut out = Vec::new();
        let encoded = fixture
            .db()
            .encode_pages(&mut out, header, &mut file, &wal, &pgnos);
        encoded.unwrap().is_some()
    };
    assert!(encode(&mut fixture, &good));
    // One bit of the content, of the page number, of the commit mark, of a salt.
    let frame = good.len() - 4120;
    for at in [frame + 24 + 2000, frame + 3, frame + 7, frame + 9] {
        let mut bad = good.clone();
        bad[at] ^= 1;
        assert!(!encode(&mut fixture, &bad), "byte {}", at - frame);
    }
    assert!(!encode(&mut fixture, &good[..frame + 100]));
    assert!(encode(&mut fixture, &good));
}

#[test]
fn a_writer_that_never_stops_loses_nothing() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut fixture = Fixture::new(4096);
    let path = fixture.directory.path().join("db.sqlite");
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let writer = std::thread::spawn({
        let stop = stop.clone();
        move || {
            let app = Connection::open(path).unwrap();
            app.busy_timeout(Duration::from_secs(20)).unwrap();
            app.execute_batch("PRAGMA wal_autocheckpoint = 0; PRAGMA cache_size = 10;")
                .unwrap();
            let mut random = Random(7);
            let mut written = 0;
            while !stop.load(Ordering::Relaxed) {
                let size = random.below(90_000) + 1;
                let end = ["COMMIT", "COMMIT", "ROLLBACK"][random.below(3) as usize];
                app.execute_batch(&format!(
                    "BEGIN IMMEDIATE; INSERT INTO t (value) VALUES (randomblob({size}));
                     DELETE FROM t WHERE id < (SELECT max(id) FROM t) - 40; {end};"
                ))
                .unwrap();
                written += 1;
            }
            written
        }
    });
    COMPARED.set(0);
    BESIDE_A_WRITER.set(true);
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(4) {
        fixture.db().sync().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.join().unwrap();
    BESIDE_A_WRITER.set(false);
    let compared = COMPARED.get();
    assert!(written > 50 && compared > 5, "{written} {compared}");
    fixture.check();
}

/// `verify` found a place to go on from, and then the WAL starts over. What is in the
/// old WAL behind that place is in the database file by then, and in no WAL.
#[test]
fn a_wal_that_starts_over_after_the_check_loses_nothing() {
    // The capture goes on from a frame, or from the header of the WAL.
    for from_the_header in [false, true] {
        let mut fixture = Fixture::new(4096);
        let insert = "INSERT INTO t (value) VALUES (randomblob(9000))";
        fixture.app.execute_batch(insert).unwrap();
        fixture.db().sync().unwrap();
        if from_the_header {
            fixture.db().checkpoint(CheckpointMode::Truncate).unwrap();
        }
        // These rows are not captured yet.
        for _ in 0..5 {
            fixture.app.execute_batch(insert).unwrap();
        }
        let path = fixture.directory.path().join("db.sqlite");
        BEFORE.set(Some(Box::new(move |db| {
            let other = Connection::open(path).unwrap();
            other.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            start_the_wal_over(
                db,
                &other,
                "UPDATE t SET value = randomblob(50) WHERE id = 1;",
            );
        })));
        fixture.db().sync().unwrap();
        assert!(BEFORE.take().is_none());
        fixture.check();
    }
}

/// The WAL starts over before the check, and again behind it. The second time a few
/// small commits lie over all that the WAL in between had, and the frames of the first
/// one follow. So no salts are left that nobody knows, and a second check finds a place
/// to go on from.
#[test]
fn a_wal_that_starts_over_twice_loses_nothing() {
    for again in [false, true] {
        let mut fixture = Fixture::new(4096);
        let insert = "INSERT INTO t (value) VALUES (randomblob(9000));";
        fixture.app.execute_batch(&insert.repeat(40)).unwrap();
        fixture.db().sync().unwrap();
        let other = Connection::open(fixture.directory.path().join("db.sqlite")).unwrap();
        other.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        // No capture has this row yet.
        start_the_wal_over(fixture.db(), &other, insert);
        if again {
            BEFORE.set(Some(Box::new(move |db| {
                let small = "UPDATE t SET value = randomblob(50) WHERE id = 1;";
                start_the_wal_over(db, &other, &small.repeat(8));
            })));
        }
        fixture.db().sync().unwrap();
        assert!(BEFORE.take().is_none());
        // Nothing proves that the last capture had all of a WAL that somebody else
        // started over.
        assert!(fixture.db().last_sync_timing().snapshot);
        fixture.check();
    }
}
