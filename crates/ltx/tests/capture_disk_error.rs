// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A disk that fails while a capture reads its last file back says nothing about
//! what is in the file. The case is from a patch of another agent.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use celld_ltx::error::Error;
use celld_ltx::host::{DirectFileSystem, FileSystem, HostDirEntry, HostFileIo, HostMetadata};
use celld_ltx::{Db, HostFile, LtxHost};
use rusqlite::Connection;

const EIO: i32 = 5;
const NEVER: u64 = u64::MAX;

/// Reads of an LTX file that reach past `from` fail.
struct Failing {
    disk: DirectFileSystem,
    from: Arc<AtomicU64>,
}

struct FailingFile(HostFile, Arc<AtomicU64>);

impl HostFileIo for FailingFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }
    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        if offset + len as u64 > self.1.load(Ordering::SeqCst) {
            return Err(io::Error::from_raw_os_error(EIO));
        }
        self.0.read_exact_at(offset, len)
    }
    fn sync_all(&mut self) -> io::Result<()> {
        self.0.sync_all()
    }
    fn file_len(&mut self) -> io::Result<u64> {
        self.0.file_len()
    }
}

impl FileSystem for Failing {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.disk.read(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.disk.read_dir(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.disk.metadata(path)
    }
    fn create(&self, path: &Path) -> io::Result<HostFile> {
        self.disk.create(path)
    }
    fn open(&self, path: &Path) -> io::Result<HostFile> {
        let file = self.disk.open(path)?;
        if path.extension().is_some_and(|extension| extension == "ltx") {
            return Ok(HostFile::from_io(FailingFile(file, self.from.clone())));
        }
        Ok(file)
    }
    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.disk.write(path, bytes)
    }
    fn sync_all(&self, path: &Path) -> io::Result<()> {
        self.disk.sync_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.disk.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_dir_all(path)
    }
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.disk.create_dir_all(path)
    }
}

/// The error names the disk, and does not ask to give the local files up.
fn names_the_disk(error: &Error) {
    let Error::Ltx(error) = error else {
        panic!("{error:?}");
    };
    assert!(!error.is_auto_recoverable(), "{error}");
    let disk = io::Error::from_raw_os_error(EIO).to_string();
    assert!(error.to_string().contains(&disk), "{error}");
}

#[test]
fn a_disk_error_is_no_damaged_file_and_moves_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    let from = Arc::new(AtomicU64::new(NEVER));
    let host = LtxHost::default().with_filesystem(Arc::new(Failing {
        disk: DirectFileSystem,
        from: from.clone(),
    }));
    let mut db = Db::open_with_host(&path, host.clone()).unwrap();
    let app = Connection::open(&path).unwrap();
    app.execute_batch(
        "PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (b BLOB);
         INSERT INTO t VALUES (randomblob(900000));",
    )
    .unwrap();
    db.sync().unwrap();
    let captured = db.pos().unwrap();
    db.close().unwrap();

    // The header, a page, and the first read of the decoder.
    for fails_from in [0, 100, 300_000] {
        let mut db = Db::open_with_host(&path, host.clone()).unwrap();
        from.store(fails_from, Ordering::SeqCst);
        names_the_disk(&db.pos().unwrap_err());
        names_the_disk(&db.sync().unwrap_err());
        // With the position known, `verify` reads the file again.
        from.store(NEVER, Ordering::SeqCst);
        assert_eq!(db.pos().unwrap(), captured);
        from.store(fails_from, Ordering::SeqCst);
        names_the_disk(&db.sync().unwrap_err());
        from.store(NEVER, Ordering::SeqCst);
        assert_eq!(db.pos().unwrap(), captured);
        db.close().unwrap();
    }
    // A file that ends too soon is damaged.
    let mut db = Db::open_with_host(&path, host).unwrap();
    let last = db.ltx_path(0, captured.txid, captured.txid);
    let bytes = std::fs::read(&last).unwrap();
    std::fs::write(&last, &bytes[..bytes.len() - 9]).unwrap();
    let Error::Ltx(error) = db.pos().unwrap_err() else {
        panic!();
    };
    assert!(error.is_auto_recoverable(), "{error}");
}
