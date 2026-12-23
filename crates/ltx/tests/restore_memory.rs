// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! How much memory the restore of a whole database takes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::ltx::{self, Header, HEADER_FLAG_NO_CHECKSUM};
use celld_ltx::{replica, ReplicaClient, TXID};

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

#[tokio::test]
async fn a_restore_holds_the_database_once() {
    const PAGE: usize = 4096;
    const PAGES: u32 = 8192;
    let root = tempfile::tempdir().unwrap();
    let client = FileReplicaClient::new(root.path().to_str().unwrap());
    for (txid, step) in [(1, 1), (2, 3), (3, 5)] {
        let pages: Vec<_> = (1..=PAGES)
            .step_by(step)
            .map(|page| (page, vec![(u64::from(page) * txid) as u8; PAGE]))
            .collect();
        let header = Header {
            version: ltx::VERSION,
            flags: HEADER_FLAG_NO_CHECKSUM,
            page_size: PAGE as u32,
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
    let size = PAGE * PAGES as usize;
    eprintln!("a restore of {size} bytes held {peak}");
    assert!(peak < size * 3 / 2, "{peak}");

    let image = std::fs::read(output).unwrap();
    assert_eq!(image.len(), size);
    for (at, page) in image.chunks(PAGE).enumerate() {
        let txid = match at {
            _ if at % 5 == 0 => 3,
            _ if at % 3 == 0 => 2,
            _ => 1,
        };
        let value = ((at + 1) * txid) as u8;
        assert!(page.iter().all(|byte| *byte == value), "page {}", at + 1);
    }
}
