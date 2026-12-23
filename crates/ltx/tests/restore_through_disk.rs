// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The restore applies one object after another to the file of the database.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::ltx::{self, Header, HEADER_FLAG_NO_CHECKSUM};
use celld_ltx::{
    replica, Db, DirectFileSystem, Error, FileSystem, HostDirEntry, HostFile, HostFileIo,
    HostMetadata, LtxHost, ReplicaClient, TXID,
};
use tokio::sync::Semaphore;

/// Numbers that look random and are the same in each run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }

    /// Bytes that do not compress, or that do.
    fn page(&mut self, size: usize) -> Vec<u8> {
        if self.below(3) == 0 {
            return vec![self.next() as u8; size];
        }
        let words = (0..size / 8).flat_map(|_| self.next().to_be_bytes());
        words.collect()
    }
}

type Pages = BTreeMap<u32, Vec<u8>>;

async fn put(client: &FileReplicaClient, txid: u64, page_size: u32, commit: u32, pages: &Pages) {
    let header = Header {
        version: ltx::VERSION,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size,
        commit,
        min_txid: TXID(txid),
        max_txid: TXID(txid),
        timestamp: 1,
        ..Header::default()
    };
    let pages: Vec<_> = pages.iter().map(|(n, page)| (*n, page.clone())).collect();
    let bytes = ltx::encode_file(&header, &pages, 0).unwrap();
    let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
    written.await.unwrap();
}

/// Names below `root`, without the objects.
fn files(root: &Path) -> Vec<String> {
    let names = std::fs::read_dir(root).unwrap();
    let mut names: Vec<_> = names
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "replica")
        .collect();
    names.sort();
    names
}

fn client(root: &Path) -> FileReplicaClient {
    FileReplicaClient::new(root.join("replica").to_str().unwrap())
}

/// The database grows and shrinks, and its transactions overwrite some pages.
#[tokio::test]
async fn random_histories_restore_to_their_last_pages() {
    for seed in 1..=40 {
        let mut random = Random(0x9E37_79B9_7F4A_7C15 ^ seed);
        let page_size = 512 << random.below(8);
        // Up to about 12 MB, so some objects come in several parts.
        let most = (12 << 20) / page_size;
        let root = tempfile::tempdir().unwrap();
        let client = client(root.path());
        let mut model = Pages::new();
        for txid in 1..=2 + random.below(8) {
            let old = model.len() as u64;
            let commit = match random.below(4) {
                _ if txid == 1 => 1 + random.below(most),
                0 => 1 + random.below(old),
                1 => old + random.below(most / 4 + 1),
                _ => old,
            };
            let mut pages = Pages::new();
            for page in old + 1..=commit {
                pages.insert(page as u32, random.page(page_size as usize));
            }
            for _ in 0..random.below(20) {
                let page = 1 + random.below(commit);
                pages.insert(page as u32, random.page(page_size as usize));
            }
            put(&client, txid, page_size as u32, commit as u32, &pages).await;
            model.extend(pages);
            model.retain(|page, _| u64::from(*page) <= commit);
        }
        let output = root.path().join("database");
        replica::restore(&client, &output, TXID(0)).await.unwrap();
        let bytes = std::fs::read(&output).unwrap();
        let expected: Vec<u8> = model.into_values().flatten().collect();
        assert!(bytes == expected, "seed {seed}, pages of {page_size}");
        assert_eq!(files(root.path()), ["database"]);
    }
}

/// The page of the past is not a page of the database that grew again.
#[tokio::test]
async fn a_database_that_grows_must_bring_its_pages() {
    let page = |value: u8| vec![value; 512];
    let root = tempfile::tempdir().unwrap();
    let client = client(root.path());
    let first = (1..=3).map(|n| (n, page(n as u8))).collect();
    put(&client, 1, 512, 3, &first).await;
    put(&client, 2, 512, 2, &Pages::from([(2, page(9))])).await;
    put(&client, 3, 512, 3, &Pages::from([(1, page(8))])).await;
    let output = root.path().join("database");
    let error = replica::restore(&client, &output, TXID(0)).await;
    let error = error.unwrap_err().to_string();
    assert!(
        error.contains("page 3") && error.contains("from 2 to 3"),
        "{error}"
    );
    assert_eq!(files(root.path()), [""; 0]);

    put(
        &client,
        3,
        512,
        3,
        &Pages::from([(1, page(8)), (3, page(7))]),
    )
    .await;
    replica::restore(&client, &output, TXID(0)).await.unwrap();
    let whole = [page(8), page(9), page(7)].concat();
    assert_eq!(std::fs::read(&output).unwrap(), whole);
}

/// Restores share the download slots of the node. With one slot and objects of
/// several parts each, all of them still end.
#[tokio::test]
async fn restores_that_share_one_slot_all_end() {
    let root = tempfile::tempdir().unwrap();
    let client = client(root.path());
    let mut random = Random(7);
    let mut whole = Vec::new();
    for txid in 1..=2 {
        let pages: Pages = (1..=300).map(|n| (n, random.page(65536))).collect();
        put(&client, txid, 65536, 300, &pages).await;
        whole = pages.into_values().flatten().collect();
    }
    let slots = Arc::new(Semaphore::new(1));
    let restore = |name: &str| {
        let output = root.path().join(name);
        replica::restore_with_download_slots(&client, output, TXID(0), slots.clone())
    };
    // Two of them have one path, as nothing stops them.
    let all = async { tokio::join!(restore("a"), restore("b"), restore("same"), restore("same")) };
    let limit = std::time::Duration::from_secs(60);
    let (a, b, c, d) = tokio::time::timeout(limit, all).await.unwrap();
    assert!(a.is_ok() && b.is_ok() && c.is_ok() && d.is_ok());
    assert_eq!(files(root.path()), ["a", "b", "same"]);
    for name in ["a", "b", "same"] {
        assert!(std::fs::read(root.path().join(name)).unwrap() == whole);
    }
}

/// A disk that takes this many bytes more.
struct Full(Arc<AtomicU64>);

struct FullFile {
    file: HostFile,
    room: Arc<AtomicU64>,
}

impl FullFile {
    fn take(&self, bytes: &[u8]) -> io::Result<()> {
        let len = bytes.len() as u64;
        let taken = self
            .room
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |room| {
                room.checked_sub(len)
            });
        taken
            .map(|_| ())
            .map_err(|_| io::Error::from(io::ErrorKind::StorageFull))
    }
}

impl HostFileIo for FullFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.take(bytes)?;
        self.file.write_all(bytes)
    }
    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.take(bytes)?;
        self.file.write_all_at(offset, bytes)
    }
    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.file.read_exact_at(offset, len)
    }
    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }
    fn file_len(&mut self) -> io::Result<u64> {
        self.file.file_len()
    }
    fn truncate(&mut self, length: u64) -> io::Result<()> {
        self.file.truncate(length)
    }
}

impl Full {
    fn file(&self, file: HostFile) -> HostFile {
        let room = self.0.clone();
        HostFile::from_io(FullFile { file, room })
    }
}

impl FileSystem for Full {
    fn temporary_file(&self, directory: Option<&Path>) -> io::Result<HostFile> {
        Ok(self.file(DirectFileSystem.temporary_file(directory)?))
    }
    fn create(&self, path: &Path) -> io::Result<HostFile> {
        Ok(self.file(DirectFileSystem.create(path)?))
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        DirectFileSystem.read(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        DirectFileSystem.read_dir(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        DirectFileSystem.metadata(path)
    }
    fn open(&self, path: &Path) -> io::Result<HostFile> {
        DirectFileSystem.open(path)
    }
    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        DirectFileSystem.write(path, bytes)
    }
    fn sync_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.sync_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        DirectFileSystem.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.remove_dir_all(path)
    }
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.create_dir_all(path)
    }
}

#[tokio::test]
async fn a_full_disk_leaves_no_database() {
    let root = tempfile::tempdir().unwrap();
    let client = client(root.path());
    let mut random = Random(3);
    let pages: Pages = (1..=2500).map(|n| (n, random.page(4096))).collect();
    put(&client, 1, 4096, 2500, &pages).await;
    let size = 2500 * 4096;
    let output = root.path().join("database");
    // It is full in the object that comes in parts, and in the database.
    for (room, fits) in [(size / 2, false), (size * 3 / 2, false), (size * 3, true)] {
        let disk = Full(Arc::new(AtomicU64::new(room)));
        let host = LtxHost::default().with_filesystem(Arc::new(disk));
        let slots = Arc::new(Semaphore::new(64));
        let restored =
            replica::restore_with_host_and_download_slots(&client, &output, TXID(0), host, slots);
        match restored.await {
            Ok(_) => assert!(fits, "{room}"),
            Err(Error::Io(error)) if error.kind() == io::ErrorKind::StorageFull => {
                assert!(!fits, "{room}");
                assert_eq!(files(root.path()), [""; 0]);
            }
            Err(error) => panic!("{room}: {error}"),
        }
    }
    let whole: Vec<u8> = pages.into_values().flatten().collect();
    assert!(std::fs::read(&output).unwrap() == whole);
}

/// The snapshot of a database, written page by page, is the file that the
/// encoder makes of all pages at once.
#[test]
fn a_snapshot_is_the_same_file_as_before() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("database");
    let mut db = Db::open(&path).unwrap();
    let app = rusqlite::Connection::open(&path).unwrap();
    app.execute_batch(
        "CREATE TABLE t (b BLOB); INSERT INTO t VALUES (randomblob(900000)), (zeroblob(90000));",
    )
    .unwrap();
    db.sync().unwrap();
    app.execute_batch("PRAGMA wal_checkpoint(PASSIVE); UPDATE t SET b = x'01' WHERE rowid = 2;")
        .unwrap();
    db.sync().unwrap();
    let mut bytes = Vec::new();
    db.snapshot_to_writer(&mut bytes).unwrap();
    let file = ltx::decode_file(&bytes).unwrap();
    let pages = ltx::decode_file_pages(&bytes).unwrap();
    assert_eq!(pages.len(), file.header.commit as usize);
    let whole = ltx::encode_file(&file.header, &pages, file.trailer.post_apply_checksum);
    assert!(bytes == whole.unwrap());
}

/// SQLite never uses the page at 1 GiB, and no object has it. Takes 4 GB of disk.
#[tokio::test]
#[ignore = "writes a database of more than 1 GiB"]
async fn the_lock_page_stays_empty() {
    use std::io::{BufReader, Read as _};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source");
    let mut db = Db::open(&path).unwrap();
    let app = rusqlite::Connection::open(&path).unwrap();
    app.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, r BLOB, b BLOB);
         WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 1080)
         INSERT INTO t SELECT id, randomblob(1000), zeroblob(1000000) FROM n;",
    )
    .unwrap();
    db.sync().unwrap();
    db.checkpoint(celld_ltx::CheckpointMode::Truncate).unwrap();
    let pos = db.pos().unwrap();
    let mut file = HostFile::from_io(DiskFile(tempfile::tempfile_in(root.path()).unwrap()));
    struct Out<'a>(&'a mut HostFile);
    impl io::Write for Out<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.write_all(bytes).map(|()| bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    db.snapshot_to_writer(&mut io::BufWriter::new(Out(&mut file)))
        .unwrap();
    let client = client(root.path());
    let host = LtxHost::default();
    let level = replica::SNAPSHOT_LEVEL;
    client
        .write_ltx_file_from_file(level, TXID(1), pos.txid, file, host)
        .await
        .unwrap();
    let output: PathBuf = root.path().join("database");
    replica::restore(&client, &output, TXID(0)).await.unwrap();
    drop(app);
    let restored = rusqlite::Connection::open(&output).unwrap();
    let check: String = restored
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    let count = "SELECT count(*) FROM t WHERE b = zeroblob(1000000)";
    let rows: i64 = restored.query_row(count, [], |row| row.get(0)).unwrap();
    assert_eq!(rows, 1080);
    drop(restored);
    db.checkpoint(celld_ltx::CheckpointMode::Truncate).unwrap();
    let mut both = [&path, &output].map(|p| BufReader::new(std::fs::File::open(p).unwrap()));
    let (mut left, mut right) = (vec![0; 4096], vec![0; 4096]);
    let pages = std::fs::metadata(&output).unwrap().len() / 4096;
    assert!(pages > 262_145, "{pages}");
    // The first page has the counter of changes, and the last ones may be newer.
    for page in 1..=pages {
        both[0].read_exact(&mut left).unwrap();
        both[1].read_exact(&mut right).unwrap();
        if page == 262_145 {
            assert!(right.iter().all(|byte| *byte == 0));
        } else if page > 10 {
            assert!(left == right, "page {page}");
        }
    }
}

struct DiskFile(std::fs::File);

impl HostFileIo for DiskFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        io::Write::write_all(&mut self.0, bytes)
    }
    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        use std::os::unix::fs::FileExt as _;
        let mut bytes = vec![0; len];
        self.0.read_exact_at(&mut bytes, offset)?;
        Ok(bytes)
    }
    fn sync_all(&mut self) -> io::Result<()> {
        self.0.sync_all()
    }
    fn file_len(&mut self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
}
