// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The page map of a paged database: how much memory it takes, and that each
//! page comes from the newest object that has it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::ltx::{self, FileInfo, Header, HEADER_FLAG_NO_CHECKSUM};
use celld_ltx::paged::{build_page_map, FileRangeReader, PageSource, RangeReader};
use celld_ltx::{replica, Error, ReplicaClient, TXID};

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

const MIB: usize = 1024 * 1024;

fn header(txid: u64, page_size: u32, commit: u32) -> Header {
    Header {
        version: ltx::VERSION,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size,
        commit,
        min_txid: TXID(txid),
        max_txid: TXID(txid),
        timestamp: 1,
        ..Header::default()
    }
}

fn uvarint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

/// Where a page is: the transaction of its object, the offset and the size.
type Place = (u64, u64, u64);

/// The objects of a large database without their pages: a header, and an index
/// that says where the pages would be.
struct Plan {
    root: tempfile::TempDir,
    infos: Vec<FileInfo>,
    model: BTreeMap<u32, Place>,
}

impl Plan {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
            infos: Vec::new(),
            model: BTreeMap::new(),
        }
    }

    fn client(&self) -> FileReplicaClient {
        FileReplicaClient::new(self.root.path().to_str().unwrap())
    }

    async fn add(&mut self, commit: u32, pages: impl Iterator<Item = u32>) {
        let txid = self.infos.len() as u64 + 1;
        let mut object = header(txid, 4096, commit).marshal().to_vec();
        let mut index = Vec::new();
        let mut offset = object.len() as u64;
        for page in pages {
            // Another size for each page and object, as compression gives.
            let size = 2000 + (u64::from(page) * 7 + txid) % 2000;
            uvarint(&mut index, u64::from(page));
            uvarint(&mut index, offset);
            uvarint(&mut index, size);
            self.model.insert(page, (txid, offset, size));
            offset += size;
        }
        index.push(0);
        self.model.retain(|page, _| *page <= commit);
        object.extend_from_slice(&index);
        object.extend_from_slice(&(index.len() as u64).to_be_bytes());
        object.extend_from_slice(&[0; ltx::TRAILER_SIZE]);
        let client = self.client();
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &object);
        self.infos.push(written.await.unwrap());
    }
}

/// Notes what is read, and has nothing.
struct Places(Arc<Mutex<Option<Place>>>);

impl RangeReader for Places {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> celld_ltx::Result<Vec<u8>> {
        *self.0.lock().unwrap() = Some((info.min_txid.0, offset, len));
        Err(Error::LTXCorrupted)
    }
}

/// A database of 4 GiB: one object with every page, and the transactions after
/// it.
#[tokio::test]
async fn the_map_of_a_large_database_is_small() {
    let _alone = ALONE.lock().await;
    const PAGES: u32 = 1 << 20;
    const LOCK: u32 = 262_145;
    let mut plan = Plan::new();
    let all = || (1..=PAGES).filter(|page| *page != LOCK);
    plan.add(PAGES, all()).await;
    for step in 2..40 {
        plan.add(PAGES, all().step_by(step * 13)).await;
    }
    // It shrinks and grows again.
    plan.add(PAGES - 5_000, 1..=1).await;
    plan.add(PAGES - 1_000, (PAGES - 4_999)..=(PAGES - 1_000))
        .await;

    let client = plan.client();
    let before = HELD.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    let map = build_page_map(&client, &plan.infos).await.unwrap();
    let peak = PEAK.load(Ordering::SeqCst) - before;
    let held = HELD.load(Ordering::SeqCst) - before;
    eprintln!("the map holds {held} bytes, and {peak} at most while it is built");
    assert!(held < 17 * MIB, "{held}");
    assert!(peak < 40 * MIB, "{peak}");

    let place = Arc::new(Mutex::new(None));
    let source = PageSource::new(map, Box::new(Places(place.clone())));
    assert_eq!(source.commit(), PAGES - 1_000);
    let edges = [1, 2, LOCK - 1, LOCK, LOCK + 1, PAGES - 5_000, PAGES - 4_999];
    let past = [PAGES - 1_000, PAGES - 999, PAGES, PAGES + 1, u32::MAX];
    let some = (1..=PAGES).step_by(997);
    for page in edges.into_iter().chain(past).chain(some) {
        *place.lock().unwrap() = None;
        let read = source.read_run_blocking(page, &|_| true, true);
        let place = place.lock().unwrap().take();
        match plan.model.get(&page) {
            // The read begins with the page, and can go on with those behind it.
            Some((txid, offset, size)) => {
                let (from, at, len) = place.unwrap();
                assert_eq!((from, at), (*txid, *offset), "page {page}");
                assert!(len >= *size, "page {page}");
            }
            None => assert!(read.unwrap().is_empty() && place.is_none(), "page {page}"),
        }
    }
}

/// Every page as the restore of the whole database has it. The first object has
/// an index that is larger than several reads.
#[tokio::test]
async fn the_pages_are_those_of_a_whole_restore() {
    let _alone = ALONE.lock().await;
    const PAGE: usize = 512;
    let root = tempfile::tempdir().unwrap();
    let client = FileReplicaClient::new(root.path().to_str().unwrap());
    let page = |number: u32, txid: u64| {
        let mut data = vec![txid as u8; PAGE];
        data[..4].copy_from_slice(&number.to_be_bytes());
        // Frames of many sizes.
        for (at, byte) in data[4..]
            .iter_mut()
            .take(number as usize * 31 % PAGE)
            .enumerate()
        {
            *byte = byte.wrapping_add((at as u8).wrapping_mul(number as u8 | 1));
        }
        (number, data)
    };
    type Pages = Box<dyn Iterator<Item = u32>>;
    let files: [(u32, Pages); 5] = [
        (60_000, Box::new(1..=60_000)),
        // Overwritten, and new ones at the end.
        (
            60_100,
            Box::new((1..=60_100).filter(|p| p % 7 == 0 || *p > 60_000)),
        ),
        // The database shrinks.
        (40_000, Box::new([1, 9, 39_999].into_iter())),
        // It grows again.
        (40_050, Box::new([2, 9].into_iter().chain(40_001..=40_050))),
        (40_050, Box::new([40_050].into_iter())),
    ];
    for (at, (commit, pages)) in files.into_iter().enumerate() {
        let txid = at as u64 + 1;
        let pages: Vec<_> = pages.map(|number| page(number, txid)).collect();
        let bytes = ltx::encode_file(&header(txid, PAGE as u32, commit), &pages, 0).unwrap();
        let (min, max) = (TXID(txid), TXID(txid));
        client.write_ltx_file(0, min, max, &bytes).await.unwrap();
    }

    let whole = root.path().join("whole");
    replica::restore(&client, &whole, TXID(0)).await.unwrap();
    let whole = std::fs::read(whole).unwrap();
    let plan = replica::calc_restore_plan(&client, TXID(0)).await.unwrap();
    let map = build_page_map(&client, &plan).await.unwrap();
    assert_eq!((map.page_size, map.commit), (PAGE as u32, 40_050));
    let reader = FileRangeReader::new(root.path().to_str().unwrap());
    let source = PageSource::new(map, Box::new(reader));

    let mut next = 1;
    while next <= source.commit() {
        let run = source.read_run_blocking(next, &|_| true, true).unwrap();
        assert_eq!(run.first().map(|(number, _)| *number), Some(next));
        // The pages of an interior page can come along, in any order.
        for (number, data) in run {
            let at = (number as usize - 1) * PAGE;
            assert!(data == whole[at..at + PAGE], "page {number}");
            if number == next {
                next += 1;
            }
        }
    }
    assert_eq!(whole.len(), 40_050 * PAGE);
    for past in [40_051, 60_100] {
        assert!(source
            .read_run_blocking(past, &|_| true, true)
            .unwrap()
            .is_empty());
    }
}
