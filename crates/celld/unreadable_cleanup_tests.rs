//! A cleanup of a database that the device cannot read ends, and the local copy
//! is discarded. No other failure discards one, and the rows that only the node
//! log holds are folded before the cell opens again.

#![allow(clippy::disallowed_methods)]

use super::*;
use crate::facet_streams::FacetStreams;
use crate::ltx_replication::Replication;
use crate::replication::DatabaseUnreadable;
use crate::runtime::{RuntimeManager, StopMode};
use celld_ltx::{DirectFileSystem, FileSystem, HostDirEntry, HostFile, HostFileIo, HostMetadata};
use std::future::Future;
use std::io;
use std::sync::atomic::AtomicI32;

const ROOT: &str = "Room:a";
const EPOCH: u64 = 1;

fn run(test: impl Future<Output = ()>) {
    asyncrt::unit_test_runtime().block_on(test);
}

/// A disk whose files under one directory can fail with one error.
#[derive(Default)]
struct Disk {
    direct: DirectFileSystem,
    fault: Mutex<Option<(PathBuf, i32)>>,
    /// The reads of an upload from a transaction file fail with this error, and not the
    /// open of the file with the look at its end.
    reads: Arc<AtomicI32>,
}

struct TransactionFile(HostFile, Arc<AtomicI32>);

impl HostFileIo for TransactionFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }
    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        match self.1.load(Ordering::SeqCst) {
            code if code != 0 && len > 1 << 20 => Err(io::Error::from_raw_os_error(code)),
            _ => self.0.read_exact_at(offset, len),
        }
    }
    fn sync_all(&mut self) -> io::Result<()> {
        self.0.sync_all()
    }
    fn file_len(&mut self) -> io::Result<u64> {
        self.0.file_len()
    }
}

impl Disk {
    fn check(&self, path: &Path) -> io::Result<()> {
        match &*self.fault.lock().unwrap() {
            Some((under, code)) if path.starts_with(under) => {
                Err(io::Error::from_raw_os_error(*code))
            }
            _ => Ok(()),
        }
    }
}

impl FileSystem for Disk {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.check(path)?;
        self.direct.read(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.direct.read_dir(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.direct.metadata(path)
    }
    fn create(&self, path: &Path) -> io::Result<HostFile> {
        self.check(path)?;
        self.direct.create(path)
    }
    fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.check(path)?;
        let file = self.direct.open(path)?;
        if path.extension().is_some_and(|extension| extension == "ltx") {
            let reads = self.reads.clone();
            return Ok(HostFile::from_io(TransactionFile(file, reads)));
        }
        Ok(file)
    }
    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.check(path)?;
        self.direct.write(path, bytes)
    }
    fn sync_all(&self, path: &Path) -> io::Result<()> {
        self.direct.sync_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.direct.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.direct.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.direct.remove_dir_all(path)
    }
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.direct.create_dir_all(path)
    }
}

/// A resident root with one facet. Each has a write that no bucket holds.
struct Node {
    directory: tempfile::TempDir,
    disk: Arc<Disk>,
    replication: Replication,
    facets: FacetStreams,
    facet: String,
}

impl Node {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let disk = Arc::new(Disk::default());
        let bucket = directory.path().join("bucket");
        let ltx = LtxRepl::assemble(
            &directory.path().join("node"),
            Arc::new(crate::local_store::LocalStore::open(&bucket).unwrap()),
            TimestampMetadataKey::default(),
            "test".into(),
            String::new(),
            None,
            "auto".into(),
            None,
            None,
            0,
            production_ltx_host().with_filesystem(disk.clone()),
            None,
            DEFAULT_DURABILITY_TIMEOUT_SECS * 1_000,
            LtxConfig::from_lookup(|_| Ok(None)),
        );
        let replication = Replication::with_ltx(Arc::new(ltx));
        let ltx = replication.ltx();
        let spec = spec(EPOCH, true);
        let facets = FacetStreams::default();
        facets.register(ROOT, &spec);
        replication.restore(ROOT, &spec).await.unwrap();
        let names = ["facet".to_string()];
        facets
            .open(
                Some(&replication),
                |cell, epoch| ltx.db_path(cell, epoch),
                ROOT,
                EPOCH,
                &names,
            )
            .await
            .unwrap();
        let node = Self {
            directory,
            disk,
            replication,
            facets,
            facet: crate::engine_api::facet_cell(ROOT, &names),
        };
        for stream in [ROOT, &node.facet] {
            node.write(stream);
        }
        node
    }

    fn ltx(&self) -> Arc<LtxRepl> {
        self.replication.ltx()
    }

    fn write(&self, stream: &str) {
        rusqlite::Connection::open(self.ltx().db_path(stream, EPOCH))
            .unwrap()
            .execute_batch("CREATE TABLE IF NOT EXISTS kept (value); INSERT INTO kept VALUES (1);")
            .unwrap();
    }

    /// Capture the write and acknowledge it from the followers' disks alone.
    fn acknowledge(&self, stream: &str) {
        let ltx = self.ltx();
        let handle = ltx.cells.lock().unwrap()[&(stream.to_string(), EPOCH)].clone();
        let mut replica = handle.replica.lock().unwrap();
        let db = replica.as_mut().unwrap().db_mut().unwrap();
        db.sync().unwrap();
        let txid = db.pos().unwrap().txid.0;
        handle.shipped_txid.store(txid, Ordering::SeqCst);
    }

    fn fail_disk(&self, stream: &str, code: i32) {
        let under = self.ltx().db_path(stream, EPOCH);
        let under = under.parent().unwrap().to_owned();
        *self.disk.fault.lock().unwrap() = Some((under, code));
    }

    fn heal_disk(&self) {
        *self.disk.fault.lock().unwrap() = None;
    }

    /// Refuse every write of the bucket.
    fn refuse_bucket(&self, refuse: bool) {
        rusqlite::Connection::open(self.directory.path().join("bucket"))
            .unwrap()
            .execute_batch(match refuse {
                true => {
                    "CREATE TRIGGER refuse BEFORE INSERT ON objects
                     BEGIN SELECT RAISE(ABORT, 'refused'); END;"
                }
                false => "DROP TRIGGER refuse;",
            })
            .unwrap();
    }

    async fn stop(&self, mode: StopMode) -> anyhow::Result<()> {
        let stop =
            RuntimeManager::stop_streams(&self.replication, &self.facets, ROOT, EPOCH, &mode);
        asyncrt::timeout(Duration::from_secs(30), stop)
            .await
            .expect("the stop retries without an end")
    }

    fn holds(&self, stream: &str) -> bool {
        self.ltx().needs_stop(stream, EPOCH, true)
    }
}

fn spec(epoch: u64, fresh: bool) -> celld_logic::RestoreSpec {
    celld_logic::RestoreSpec {
        epoch,
        fresh,
        took_over: false,
        resume_local: false,
        prior: None,
    }
}

#[test]
fn an_unreadable_root_ends_its_cleanup_and_keeps_its_tail() {
    run(async {
        let node = Node::start().await;
        node.acknowledge(ROOT);
        node.write(ROOT);
        node.fail_disk(ROOT, libc::EIO);

        let error = node.stop(StopMode::Rebase).await.unwrap_err();
        assert!(error.is::<DatabaseUnreadable>(), "{error:#}");
        assert!(node.holds(ROOT), "only the core decides to discard");

        node.stop(StopMode::Discard).await.unwrap();
        assert!(!node.holds(ROOT) && !node.holds(&node.facet));
        node.heal_disk();
        let ltx = node.ltx();
        assert!(!ltx.db_path(ROOT, EPOCH).exists());
        assert!(!ltx.all_tails_tiered(), "the node must not seal its log");
        // This node has no log to fold, so the activation must fail. An empty
        // database in its place would lose the acknowledged row.
        let opened = node.replication.restore(ROOT, &spec(2, false)).await;
        let error = opened.map(|_| ()).expect_err("the tail was not folded");
        assert!(error.to_string().contains("un-drained bundle tail"));
    });
}

#[test]
fn a_failure_that_can_pass_discards_nothing() {
    run(async {
        for (stream, code) in [(ROOT, libc::ENOSPC), (ROOT, libc::EMFILE)] {
            let node = Node::start().await;
            node.fail_disk(stream, code);
            let error = node.stop(StopMode::Rebase).await.unwrap_err();
            assert!(!error.is::<DatabaseUnreadable>(), "{error:#}");
            node.heal_disk();
            node.stop(StopMode::Rebase).await.unwrap();
            assert!(node.ltx().epoch_replicated(ROOT, EPOCH).await);
        }
        let node = Node::start().await;
        node.refuse_bucket(true);
        let error = node.stop(StopMode::Rebase).await.unwrap_err();
        assert!(!error.is::<DatabaseUnreadable>(), "{error:#}");
        node.refuse_bucket(false);
        node.stop(StopMode::Rebase).await.unwrap();
        assert!(node.ltx().epoch_replicated(ROOT, EPOCH).await);
    });
}

#[test]
fn an_unreadable_facet_ends_the_cleanup_and_the_reset_discards_it() {
    run(async {
        let node = Node::start().await;
        node.write(&node.facet);
        node.fail_disk(&node.facet, libc::EIO);

        let error = node.stop(StopMode::Rebase).await.unwrap_err();
        assert!(error.is::<DatabaseUnreadable>(), "{error:#}");
        assert!(node.ltx().epoch_replicated(ROOT, EPOCH).await);
        assert!(!node.holds(ROOT) && node.holds(&node.facet));

        node.stop(StopMode::Discard).await.unwrap();
        assert!(!node.holds(&node.facet));
    });
}

/// A large transaction is read while it goes up. What fails then can be the disk, or
/// the bucket, and only the disk gives the database up.
#[test]
fn a_disk_that_fails_during_an_upload_counts_and_a_bucket_does_not() {
    run(async {
        for (code, refuse, discards) in [
            (libc::EIO, false, true),
            (libc::ENOMEM, false, false),
            (0, true, false),
        ] {
            let node = Node::start().await;
            rusqlite::Connection::open(node.ltx().db_path(ROOT, EPOCH))
                .unwrap()
                .execute_batch("INSERT INTO kept VALUES (randomblob(9000000));")
                .unwrap();
            node.disk.reads.store(code, Ordering::SeqCst);
            if refuse {
                node.refuse_bucket(true);
            }
            let error = node.stop(StopMode::Rebase).await.unwrap_err();
            assert!(format!("{error:#}").contains("ltx upload"), "{error:#}");
            assert_eq!(error.is::<DatabaseUnreadable>(), discards, "{error:#}");

            node.disk.reads.store(0, Ordering::SeqCst);
            if refuse {
                node.refuse_bucket(false);
            }
            node.stop(StopMode::Rebase).await.unwrap();
            assert!(node.ltx().epoch_replicated(ROOT, EPOCH).await);
        }
    });
}
