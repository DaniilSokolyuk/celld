// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! How much memory the restore and the snapshot of a whole database take.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::ltx::{self, Header, HEADER_FLAG_NO_CHECKSUM};
use celld_ltx::{replica, CheckpointMode, Db, ReplicaClient, TXID};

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

/// The allocator counts for the whole process, so one test runs at a time.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Pages that do not compress, and that name themselves.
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

/// A restore holds the parts of the objects that it works on, and not the
/// database.
#[tokio::test]
async fn the_memory_of_a_restore_does_not_follow_the_database() {
    let _alone = ALONE.lock().await;
    const PAGES: u32 = 24_576;
    let root = tempfile::tempdir().unwrap();
    let client = FileReplicaClient::new(root.path().to_str().unwrap());
    for (txid, step) in [(1, 1), (2, 3), (3, 5)] {
        let pages: Vec<_> = (1..=PAGES)
            .step_by(step)
            .map(|number| (number, page(number, txid)))
            .collect();
        let header = Header {
            version: ltx::VERSION,
            flags: HEADER_FLAG_NO_CHECKSUM,
            page_size: 4096,
            commit: PAGES,
            min_txid: TXID(txid),
            max_txid: TXID(txid),
            timestamp: 1,
            ..Header::default()
        };
        let bytes = ltx::encode_file(&header, &pages, 0).unwrap();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }

    let output = root.path().join("database");
    let before = HELD.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    replica::restore(&client, &output, TXID(0)).await.unwrap();
    let peak = PEAK.load(Ordering::SeqCst) - before;
    eprintln!("a restore of {PAGES} pages held {peak} bytes");
    assert!(peak < 24 << 20, "{peak}");

    let image = std::fs::read(output).unwrap();
    assert_eq!(image.len(), PAGES as usize * 4096);
    for (at, data) in image.chunks(4096).enumerate() {
        let txid = match at {
            _ if at % 5 == 0 => 3,
            _ if at % 3 == 0 => 2,
            _ => 1,
        };
        assert!(data == page(at as u32 + 1, txid), "page {}", at + 1);
    }
}

/// A snapshot holds one page after another, and not the database.
#[tokio::test]
async fn the_memory_of_a_snapshot_does_not_follow_the_database() {
    let _alone = ALONE.lock().await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("database");
    let mut db = Db::open(&path).unwrap();
    let app = rusqlite::Connection::open(&path).unwrap();
    app.execute_batch("CREATE TABLE t (b BLOB); INSERT INTO t VALUES (randomblob(40000000));")
        .unwrap();
    db.sync().unwrap();
    db.checkpoint(CheckpointMode::Truncate).unwrap();
    drop(app);

    let mut file = std::fs::File::create(root.path().join("snapshot")).unwrap();
    let before = HELD.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    db.snapshot_to_writer(&mut file).unwrap();
    let peak = PEAK.load(Ordering::SeqCst) - before;
    eprintln!("a snapshot of 40 MB held {peak} bytes");
    assert!(file.metadata().unwrap().len() > 40_000_000);
    assert!(peak < 4 << 20, "{peak}");
}
