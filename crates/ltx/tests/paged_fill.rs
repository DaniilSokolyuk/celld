// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The background fill of a paged database reads the objects of its chain, and not
//! one page after another, and a scan joins the pages that lie together.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::ltx::FileInfo;
use celld_ltx::paged::{build_page_map, FileRangeReader, PageSource, RangeReader};
use celld_ltx::paged_vfs::{self, Beside, Cut, Hydrator};
use celld_ltx::{replica, Db, Error, ReplicaClient, TXID};
use rusqlite::{Connection, OpenFlags};

/// Counts the reads, and fails each one whose number `fails` picks.
struct Reads {
    reader: FileRangeReader,
    count: Arc<AtomicUsize>,
    fails: fn(usize) -> bool,
}

impl RangeReader for Reads {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> celld_ltx::Result<Vec<u8>> {
        if (self.fails)(self.count.fetch_add(1, Ordering::SeqCst)) {
            return Err(Error::Other("the bucket is away".into()));
        }
        self.reader.read_range(info, offset, len)
    }
}

const OBJECTS: usize = 60;

/// A database of 12 MB in 60 transactions, each of which writes all over it.
async fn chain(root: &Path) -> FileReplicaClient {
    let path = root.join("source");
    let mut db = Db::open(&path).unwrap();
    let app = Connection::open(&path).unwrap();
    app.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, b BLOB); CREATE INDEX tk ON t (k);",
    )
    .unwrap();
    db.sync().unwrap();
    for step in 1..OBJECTS {
        app.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 170)
             INSERT INTO t SELECT NULL, abs(random()), randomblob(1000) FROM n",
            [],
        )
        .unwrap();
        app.execute(
            "UPDATE t SET b = randomblob(1000) WHERE id % 97 = ?1",
            [step],
        )
        .unwrap();
        db.sync().unwrap();
    }
    let client = FileReplicaClient::new(root.join("replica").to_str().unwrap());
    for txid in 1..=db.pos().unwrap().txid.0 {
        let bytes = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }
    client
}

async fn fill(fails: fn(usize) -> bool) -> (usize, usize) {
    let root = tempfile::tempdir().unwrap();
    let client = chain(root.path()).await;
    let whole = root.path().join("whole");
    replica::restore(&client, &whole, TXID(0)).await.unwrap();
    let plan = replica::calc_restore_plan(&client, TXID(0)).await.unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let reads = Reads {
        reader: FileRangeReader::new(root.path().join("replica").to_str().unwrap()),
        count: count.clone(),
        fails,
    };
    let map = build_page_map(&client, &plan).await.unwrap();
    let source = PageSource::new(map, Box::new(reads));
    let (name, path) = (
        paged_vfs::next_registration_name(),
        root.path().join("cell"),
    );
    paged_vfs::register_paged_vfs(&name, None, &path, Cut::new(Arc::new(source))).unwrap();
    let cell = Connection::open_with_flags_and_vfs(&path, OpenFlags::default(), &*name).unwrap();
    // A request knows the tree by now, so the leaves have been named.
    let top = "SELECT count(*) FROM t WHERE id IN (1, 3000, 9000)";
    let asked = cell.query_row(top, [], |row| row.get::<_, i64>(0));
    count.store(0, Ordering::SeqCst);
    let mut fill = Hydrator::open(&name, &path).unwrap();
    let mut failed = 0;
    loop {
        match fill.step(256) {
            Ok(progress) if progress.complete() => break,
            Ok(_) => {}
            Err(_) => failed += 1,
        }
        assert!(failed < 1_000);
    }
    let reads = count.load(Ordering::SeqCst);
    // The requests need the bucket no more.
    assert!(std::fs::read(&path).unwrap() == std::fs::read(&whole).unwrap());
    let rows: i64 = cell
        .query_row("SELECT count(*) FROM t WHERE length(b) = 1000", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(rows, 170 * (OBJECTS as i64 - 1));
    assert_eq!(count.load(Ordering::SeqCst), reads);
    assert!(failed > 0 || asked.unwrap() == 3);
    paged_vfs::unregister_paged_vfs(&name).unwrap();
    (reads, failed)
}

#[tokio::test]
async fn the_fill_reads_objects_and_not_pages() {
    let (reads, failed) = fill(|_| false).await;
    eprintln!("{reads} reads for {OBJECTS} objects");
    assert_eq!(failed, 0);
    assert!(reads <= 2 * OBJECTS, "{reads}");
}

/// One failed read once ended the fill for as long as the cell was open.
#[tokio::test]
async fn a_failed_read_does_not_end_the_fill() {
    let (reads, failed) = fill(|read| read % 5 == 4).await;
    eprintln!("{reads} reads, {failed} steps failed");
    assert!(failed > 3, "{failed}");
}

/// The reads that one statement on a cold database takes.
async fn reads_of(client: &FileReplicaClient, root: &Path, sql: &str) -> usize {
    let plan = replica::calc_restore_plan(client, TXID(0)).await.unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let reads = Reads {
        reader: FileRangeReader::new(root.join("replica").to_str().unwrap()),
        count: count.clone(),
        fails: |_| false,
    };
    let source = PageSource::new(
        build_page_map(client, &plan).await.unwrap(),
        Box::new(reads),
    );
    let name = paged_vfs::next_registration_name();
    let path = root.join(&name);
    paged_vfs::register_paged_vfs(&name, None, &path, Cut::new(Arc::new(source))).unwrap();
    let cell = Connection::open_with_flags_and_vfs(&path, OpenFlags::default(), &*name).unwrap();
    // The schema, whose pages a request finds in memory.
    let tables = "SELECT count(*) FROM sqlite_schema";
    cell.query_row(tables, [], |row| row.get::<_, i64>(0))
        .unwrap();
    count.store(0, Ordering::SeqCst);
    cell.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
    drop(cell);
    paged_vfs::unregister_paged_vfs(&name).unwrap();
    count.load(Ordering::SeqCst)
}

#[tokio::test]
async fn a_scan_joins_the_leaves_that_lie_together() {
    let root = tempfile::tempdir().unwrap();
    // 40 MB in one transaction: 10000 leaves, one after another.
    let path = root.path().join("source");
    let mut db = Db::open(&path).unwrap();
    let app = Connection::open(&path).unwrap();
    app.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40000)
         INSERT INTO t SELECT i, randomblob(900) FROM n;",
    )
    .unwrap();
    db.sync().unwrap();
    let client = FileReplicaClient::new(root.path().join("replica").to_str().unwrap());
    for txid in 1..=db.pos().unwrap().txid.0 {
        let bytes = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }
    let scan = reads_of(&client, root.path(), "SELECT count(length(b)) FROM t").await;
    let point = reads_of(
        &client,
        root.path(),
        "SELECT length(b) FROM t WHERE id = 30000",
    )
    .await;
    eprintln!("a scan of 10000 leaves takes {scan} reads, a row {point}");
    assert!(scan < 200, "{scan}");
    // One for each level.
    assert!(point <= 3, "{point}");
}

/// The tables of a database that is written over time lie among each other, and so do
/// their leaves in each object.
#[tokio::test]
async fn a_scan_is_not_disturbed_by_the_leaves_of_other_tables() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source");
    let mut db = Db::open(&path).unwrap();
    let app = Connection::open(&path).unwrap();
    app.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB);
         CREATE TABLE u (id INTEGER PRIMARY KEY, k BLOB, b BLOB);
         CREATE INDEX uk ON u (k);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4000)
         INSERT INTO t SELECT i, randomblob(900) FROM n;",
    )
    .unwrap();
    for _ in 0..200 {
        app.execute_batch(
            "BEGIN;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40)
             INSERT INTO t SELECT NULL, randomblob(900) FROM n;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40)
             INSERT INTO u SELECT NULL, randomblob(100), randomblob(900) FROM n;
             COMMIT;",
        )
        .unwrap();
    }
    db.sync().unwrap();
    let client = FileReplicaClient::new(root.path().join("replica").to_str().unwrap());
    for txid in 1..=db.pos().unwrap().txid.0 {
        let bytes = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }
    let sql = "SELECT count(length(b)) FROM t";
    let one = reads_of(&client, root.path(), sql).await;
    // Another statement walks another tree at the same time.
    let sql = "SELECT count(length(t.b) + length(u.b)) FROM t JOIN u USING (id)";
    let both = reads_of(&client, root.path(), sql).await;
    eprintln!("a scan of one table of three takes {one} reads, a join {both}");
    assert!(one < 100, "{one}");
    assert!(both < 200, "{both}");
}

/// A chain whose leaves lie one after another: rows of 3000 bytes with a chain of
/// overflow pages every tenth, and an index.
async fn scanned(root: &Path, rows: usize) -> FileReplicaClient {
    let path = root.join("source");
    let mut db = Db::open(&path).unwrap();
    let app = Connection::open(&path).unwrap();
    app.execute_batch(&format!(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k BLOB, b BLOB); CREATE INDEX tk ON t (k);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
         INSERT INTO t SELECT i, randomblob(200), randomblob(iif(i % 10, 3000, 30000)) FROM n;"
    ))
    .unwrap();
    db.sync().unwrap();
    let client = FileReplicaClient::new(root.join("replica").to_str().unwrap());
    for txid in 1..=db.pos().unwrap().txid.0 {
        let bytes = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }
    client
}

/// The database of [`scanned`], paged in.
struct Scanned {
    root: tempfile::TempDir,
    name: String,
    path: std::path::PathBuf,
    count: Arc<AtomicUsize>,
    beside: Arc<Beside>,
}

impl Scanned {
    async fn new(room: bool, memory: u64) -> Self {
        Self::open(3_000, None, move || room, memory).await
    }

    /// `memory` is for what the disk does not take, and `room` tells whether it does.
    async fn open(
        rows: usize,
        base: Option<&str>,
        room: impl Fn() -> bool + Send + Sync + 'static,
        memory: u64,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let client = scanned(root.path(), rows).await;
        let plan = replica::calc_restore_plan(&client, TXID(0)).await.unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let reads = Reads {
            reader: FileRangeReader::new(root.path().join("replica").to_str().unwrap()),
            count: count.clone(),
            fails: |_| false,
        };
        let map = build_page_map(&client, &plan).await.unwrap();
        let source = Arc::new(PageSource::new(map, Box::new(reads)));
        let beside = Arc::new(Beside::new(memory, move |_| room()));
        let name = paged_vfs::next_registration_name();
        let path = root.path().join("cell");
        let cut = Cut::beside(source, beside.clone());
        paged_vfs::register_paged_vfs(&name, base, &path, cut).unwrap();
        Self {
            root,
            name,
            path,
            count,
            beside,
        }
    }

    fn connect(&self) -> Connection {
        let flags = OpenFlags::default();
        Connection::open_with_flags_and_vfs(&self.path, flags, &*self.name).unwrap()
    }

    fn source(&self) -> Connection {
        Connection::open(self.root.path().join("source")).unwrap()
    }

    /// The reads of the bucket that a scan takes. SQLite remembers pages, so it has a
    /// connection of its own.
    fn scan(&self) -> usize {
        let before = self.count.load(Ordering::SeqCst);
        assert_eq!(answer(&self.connect(), SCAN), answer(&self.source(), SCAN));
        self.count.load(Ordering::SeqCst) - before
    }

    /// What the file takes, without its holes.
    fn on_disk(&self) -> u64 {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::metadata(&self.path).unwrap().blocks() * 512
    }
}

impl Drop for Scanned {
    fn drop(&mut self) {
        paged_vfs::unregister_paged_vfs(&self.name).unwrap();
        assert_eq!(self.beside.bytes(), 0, "a closed database keeps no memory");
    }
}

fn answer(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// Every byte of the table, so a page of zeros or of another place shows.
const SCAN: &str = "SELECT sum(unicode(hex(substr(b, -9))) + length(k) + length(b)) FROM t";

#[tokio::test]
async fn a_disk_without_room_gets_no_pages_of_a_scan() {
    let roomy = Scanned::new(true, 16 << 20).await;
    let with_room = [roomy.scan(), roomy.scan()];
    assert_eq!(roomy.beside.bytes(), 0);
    let tight = Scanned::new(false, 16 << 20).await;
    let without = [tight.scan(), tight.scan(), tight.scan()];
    eprintln!("reads of a scan and the next: with room {with_room:?}, without {without:?}");
    assert_eq!(with_room[1], 0);
    assert!(roomy.on_disk() > 15_000_000, "{}", roomy.on_disk());
    assert_eq!(tight.on_disk(), 0);
    // Each scan costs what the first one does with room.
    let most = with_room[0] + with_room[0] / 10;
    assert!(without.iter().all(|reads| *reads <= most), "{without:?}");
    // At rest the memory comes back.
    assert!((8 << 20..=16 << 20).contains(&tight.beside.bytes()));
    tight.beside.rest();
    assert!(tight.beside.bytes() > 0);
    tight.beside.rest();
    assert_eq!(tight.beside.bytes(), 0);
    // All of it fits into the memory.
    let large = Scanned::new(false, 64 << 20).await;
    assert!(large.scan() > 0);
    assert_eq!(large.scan(), 0);
    // Without the memory the pages go to the disk.
    let off = Scanned::new(false, 0).await;
    assert!(off.scan() > 0 && off.scan() == 0);
    assert!(off.on_disk() > 15_000_000);
}

#[tokio::test]
async fn the_room_of_the_disk_comes_and_goes_in_a_scan() {
    let asked = AtomicUsize::new(0);
    let room = move || asked.fetch_add(1, Ordering::SeqCst).is_multiple_of(3);
    let paged = Scanned::open(3_000, None, room, 16 << 20).await;
    paged.scan();
    paged.scan();
    let mut fill = Hydrator::open(&paged.name, &paged.path).unwrap();
    assert!(fill.step(u32::MAX).unwrap().complete());
    assert_eq!(paged.scan(), 0);
    drop(fill);
    let room = Arc::new(AtomicUsize::new(0));
    let now = room.clone();
    let paged = Scanned::open(300, None, move || now.load(Ordering::SeqCst) > 0, 16 << 20).await;
    paged.scan();
    assert!(paged.beside.bytes() > 0);
    room.store(1, Ordering::SeqCst);
    paged.beside.rest();
    assert_eq!(paged.beside.bytes(), 0);
}

type Row = (i64, Vec<u8>, Vec<u8>);

fn rows(db: &Connection) -> Vec<Row> {
    let mut rows = db.prepare_cached("SELECT * FROM t ORDER BY id").unwrap();
    let row = |row: &rusqlite::Row| Ok((row.get(0)?, row.get(1)?, row.get(2)?));
    let rows = rows.query_map([], row).unwrap();
    rows.map(Result::unwrap).collect()
}

/// A page in memory is of the cut, so what the database writes is newer. A plain database
/// goes the same way beside the paged one.
#[tokio::test]
async fn a_write_wins_over_a_page_in_memory() {
    let set = |of: &str, value: &str| {
        format!(
            "UPDATE t SET b = CAST('{value}' || id || printf('%.2990c', '-') AS BLOB) WHERE {of}"
        )
    };
    // The same pages again and again, and others beside them.
    let changes = [
        set("id % 7 = 0", "one"),
        format!("BEGIN; {}; ROLLBACK", set("id % 3 = 0", "undone")),
        format!("BEGIN; {}; COMMIT", set("id % 7 = 0", "two")),
        format!(
            "SAVEPOINT s; {}; ROLLBACK TO s; RELEASE s",
            set("id % 7 = 1", "undone")
        ),
        "DELETE FROM t WHERE id % 5 = 0".into(),
        "INSERT INTO t SELECT id + 10000, k, b FROM t WHERE id % 11 = 0".into(),
        "DELETE FROM t WHERE id BETWEEN 100 AND 400".into(),
        "VACUUM".into(),
        "INSERT INTO t SELECT id + 20000, k, b FROM t".into(),
        set("id % 2 = 0", "three"),
    ];
    for (memory, restart) in [(1 << 20, false), (64 << 20, false), (64 << 20, true)] {
        let paged = Scanned::open(600, None, || false, memory).await;
        let (db, source) = (paged.connect(), paged.source());
        let other = paged.connect();
        for db in [&db, &source, &other] {
            db.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            // SQLite asks for each page.
            db.pragma_update(None, "cache_size", 2).unwrap();
        }
        for change in &changes {
            // Another connection keeps what it saw at first, over the change and the
            // checkpoint, which cannot go to the end then.
            other.execute_batch("BEGIN").unwrap();
            let before = rows(&other);
            assert_eq!(before, rows(&source), "before {change}");
            for db in [&db, &source] {
                db.execute_batch(change).unwrap();
            }
            assert_eq!(rows(&db), rows(&source), "{change}");
            let checkpoint = |db: &Connection, mode| {
                let sql = format!("PRAGMA wal_checkpoint({mode})");
                db.query_row(&sql, [], |_| Ok(())).unwrap();
            };
            checkpoint(&db, "PASSIVE");
            assert_eq!(rows(&other), before, "the snapshot over {change}");
            other.execute_batch("COMMIT").unwrap();
            assert_eq!(rows(&other), rows(&source), "after {change}");
            checkpoint(&db, if restart { "RESTART" } else { "TRUNCATE" });
            assert_eq!(rows(&db), rows(&source), "after the checkpoint of {change}");
            let check = "PRAGMA integrity_check";
            let check = db.query_row(check, [], |row| row.get::<_, String>(0));
            assert_eq!(check.unwrap(), "ok", "{change}");
        }
    }
}

/// The disk seems to have room, and has none when the page comes.
#[tokio::test]
async fn a_read_goes_on_when_the_disk_is_full() {
    full::register();
    let paged = Scanned::open(3_000, Some(full::NAME), || true, 16 << 20).await;
    assert!(paged.scan() > 0);
    // Nothing may stay in memory.
    let off = Scanned::open(30, Some(full::NAME), || true, 0).await;
    assert!(off.scan() > 0);
    full::NOW.store(false, Ordering::SeqCst);
    paged.beside.rest();
    assert!(paged.scan() > 0, "a page that was not written counts");
    assert_eq!(paged.scan(), 0);
}

/// A VFS whose writes fail as those on a full disk do.
mod full {
    use rusqlite::ffi;
    use std::os::raw::{c_char, c_int, c_void};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::OnceLock;

    pub const NAME: &str = "full-disk";
    pub static NOW: AtomicBool = AtomicBool::new(true);
    static METHODS: OnceLock<(ffi::sqlite3_io_methods, ffi::sqlite3_io_methods)> = OnceLock::new();

    unsafe fn base() -> *mut ffi::sqlite3_vfs {
        ffi::sqlite3_vfs_find(std::ptr::null())
    }

    pub fn register() {
        // SAFETY: the VFS lives as long as the process, and is the default one but for a name
        // and for `open`.
        unsafe {
            let mut vfs = *base();
            vfs.zName = c"full-disk".as_ptr();
            vfs.pNext = std::ptr::null_mut();
            vfs.xOpen = Some(open);
            ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0);
        }
    }

    unsafe extern "C" fn open(
        _: *mut ffi::sqlite3_vfs,
        name: *const c_char,
        file: *mut ffi::sqlite3_file,
        flags: c_int,
        out: *mut c_int,
    ) -> c_int {
        let rc = ((*base()).xOpen.unwrap())(base(), name, file, flags, out);
        if rc == ffi::SQLITE_OK && flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
            let (_, full) = METHODS.get_or_init(|| {
                let real = *(*file).pMethods;
                let mut full = real;
                full.xWrite = Some(write);
                (real, full)
            });
            (*file).pMethods = full;
        }
        rc
    }

    unsafe extern "C" fn write(
        file: *mut ffi::sqlite3_file,
        bytes: *const c_void,
        amount: c_int,
        offset: ffi::sqlite3_int64,
    ) -> c_int {
        match NOW.load(Ordering::SeqCst) {
            true => ffi::SQLITE_FULL,
            false => (METHODS.get().unwrap().0.xWrite.unwrap())(file, bytes, amount, offset),
        }
    }
}
