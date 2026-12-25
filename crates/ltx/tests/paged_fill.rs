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
use celld_ltx::paged_vfs::{self, Cut, Hydrator};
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
