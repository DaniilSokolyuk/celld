// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! How much memory a compaction round takes, and what it does without a disk.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::host::{DirectFileSystem, FileSystem, HostDirEntry, HostMetadata};
use celld_ltx::ltx::{self, Header, HEADER_FLAG_NO_CHECKSUM};
use celld_ltx::replica_compactor::ReplicaCompactor;
use celld_ltx::{HostFile, LtxHost, ReplicaClient, TXID};

struct Counted;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator as it came.
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Ordering::SeqCst) + layout.size();
        PEAK.fetch_max(held, Ordering::SeqCst);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::SeqCst);
        System.dealloc(pointer, layout);
    }
}

#[global_allocator]
static ALLOCATOR: Counted = Counted;

/// A disk that has no room for a scratch file.
struct Full(DirectFileSystem);

impl FileSystem for Full {
    fn temporary_file(&self, _: Option<&Path>) -> io::Result<HostFile> {
        Err(io::ErrorKind::StorageFull.into())
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.0.read(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.0.read_dir(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.0.metadata(path)
    }
    fn create(&self, path: &Path) -> io::Result<HostFile> {
        self.0.create(path)
    }
    fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.0.open(path)
    }
    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.0.write(path, bytes)
    }
    fn sync_all(&self, path: &Path) -> io::Result<()> {
        self.0.sync_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.0.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.0.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.0.remove_dir_all(path)
    }
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.0.create_dir_all(path)
    }
}

/// A page that does not compress, and that names itself.
fn page(number: u32, txid: u64) -> Vec<u8> {
    let mut state = (u64::from(number) << 8 | txid).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut word = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_be_bytes()
    };
    (0..512).flat_map(|_| word()).collect()
}

/// Large transactions between small ones, which overwrite each other: 50 MB.
async fn bucket(root: &Path) -> FileReplicaClient {
    let client = FileReplicaClient::new(root.to_str().unwrap());
    for txid in 1..=20_u64 {
        // The first one has the whole database.
        let (first, pages) = match txid {
            1 => (1, 3_000),
            _ if txid % 4 == 0 => (1 + (txid as u32 * 97) % 900, 1_900),
            _ => (1 + (txid as u32 * 97) % 900, 3),
        };
        let pages: Vec<_> = (first..first + pages)
            .map(|number| (number, page(number, txid)))
            .collect();
        let header = Header {
            version: ltx::VERSION,
            flags: HEADER_FLAG_NO_CHECKSUM,
            page_size: 4096,
            commit: 3_000,
            min_txid: TXID(txid),
            max_txid: TXID(txid),
            timestamp: 1,
            ..Header::default()
        };
        let bytes = ltx::encode_file(&header, &pages, 0).unwrap();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }
    client
}

/// The one test here, because the allocator counts for the whole process.
#[tokio::test]
async fn the_memory_of_a_compaction_does_not_follow_its_sources() {
    let mut objects = Vec::new();
    let mut peaks = Vec::new();
    // The files of this node, those of the bucket only, and no room for either.
    for (local, full) in [(true, false), (false, false), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let client = bucket(root.path()).await;
        let mut host = LtxHost::default();
        if full {
            host = host.with_filesystem(Arc::new(Full(DirectFileSystem)));
        }
        let mut compactor = ReplicaCompactor::new(&client).with_host(host);
        if local {
            compactor = compactor.with_local_path(root.path());
        }
        let before = HELD.load(Ordering::SeqCst);
        PEAK.store(before, Ordering::SeqCst);
        let output = compactor.compact(1).await.unwrap().unwrap();
        peaks.push(PEAK.load(Ordering::SeqCst) - before);
        assert_eq!((output.input_files, output.info.max_txid), (20, TXID(20)));
        let object = client.open_ltx_file(1, TXID(1), TXID(20)).await.unwrap();
        ltx::decode_file(&object).unwrap();
        objects.push(object);
    }
    eprintln!("the rounds held {peaks:?} bytes");
    assert!(objects[0] == objects[1] && objects[0] == objects[2]);
    assert!(peaks[0] < 6 << 20 && peaks[1] < 6 << 20, "{peaks:?}");
    // The old way, which this measures too.
    assert!(peaks[2] > 45 << 20, "{peaks:?}");
}
