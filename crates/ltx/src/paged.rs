//! paged.rs — read-on-demand paging from replica objects.
//!
//! The read path of paged restore, ported from Litestream's
//! VFS. A cold cell serves a page by fetching only that page's frame from the
//! bucket instead of downloading its whole restore chain: build a page map from
//! each planned object's trailing page index, then range-read and decode one
//! frame per demanded page.
//!
//! An LTX file ends with `[page index][8-byte index length][16-byte trailer]`,
//! and every object celld writes carries the index (`codec::Encoder::close`),
//! so the map reads the index tail-first and never downloads the frames it does
//! not need.

use crate::client::ReplicaClient;
use crate::codec::{decode_page_frame_of, PageIndexDecoder};
use crate::error::{Error, Result};
use crate::ltx::{FileInfo, Header, HEADER_SIZE, TRAILER_SIZE};
use crate::ltx_file_path;
use crate::TXID;
use futures_util::StreamExt;
use std::collections::HashMap;
use std::io::Read;
use std::io::Seek;
use std::sync::Mutex;

/// Bytes fetched from the object tail first, sized to hold the whole page index
/// of an ordinary object in one read; a larger index needs a second read. A
/// fold of thirty 1 MB rows indexes ~8,000 pages in ~70 KiB, so 32 KiB cost
/// every object of the 5 GB whale a second round trip: its map took 12 s on
/// the node. Bytes are cheap on a ranged read; rounds are the cost.
const TAIL_FETCH_BYTES: u64 = 256 * 1024;

/// Width of the big-endian page-index-length field, between the index and the
/// trailer.
const INDEX_LEN_FIELD: u64 = 8;

/// The most frame bytes one fault fetches. A fault brings its page's whole
/// run — the consecutive pages stored as adjacent frames of the same object,
/// which is how a snapshot or compaction lays a b-tree's leaves and a blob's
/// overflow chain out — so a sequential read costs one round-trip per run
/// instead of one per 4KiB page. 64 pages caps the waste on a scattered
/// point lookup, whose interior pages sit in runs it will not read.
pub const READAHEAD_BYTES: u64 = 1024 * 1024;

/// What one read of the background fill covers of an object at most, as it is
/// stored, and decoded.
const FILL_PART_BYTES: u64 = 1024 * 1024;
pub(crate) const FILL_PART_DECODED_BYTES: u64 = 2 * 1024 * 1024;

/// Pages of the past, or pages that the file has, lie between those that the fill
/// wants. Up to this many bytes of them are read along: they cost less time than
/// one more request.
const FILL_GAP_BYTES: u64 = 64 * 1024;

/// Object page indexes fetched at once while building a map: a whale's plan
/// of ~200 objects in a few rounds. Each holds a tail fetch at most.
const INDEX_FETCH_CONCURRENCY: usize = 32;

/// How much of an index that is larger than the tail fetch is read at once. The
/// index of a whole database has an entry for each page, about 9 MB for 4 GB.
const INDEX_WINDOW_BYTES: u64 = 2 * 1024 * 1024;

/// The page index of one object: the range of the file that is still to read,
/// and the part behind it, which came with the tail.
struct IndexTail {
    unread: std::ops::Range<u64>,
    read: Vec<u8>,
}

/// Fetches the end of one object's page index with a ranged read, without
/// downloading the object: it reads the tail and takes the index length from
/// the 8-byte field before the trailer.
async fn fetch_index_tail<C: ReplicaClient>(client: &C, info: &FileInfo) -> Result<IndexTail> {
    let size = u64::try_from(info.size).map_err(|_| Error::LTXCorrupted)?;
    let footer = INDEX_LEN_FIELD + TRAILER_SIZE as u64;
    if size < footer {
        return Err(Error::LTXCorrupted);
    }

    let tail_len = TAIL_FETCH_BYTES.min(size);
    let tail_start = size - tail_len;
    let mut tail = read_exactly(client, info, tail_start, tail_len).await?;

    // The index-length field sits just before the trailer; the index precedes
    // it, and can begin before the tail.
    let field_at = tail.len() - footer as usize;
    let index_len = u64::from_be_bytes(
        tail[field_at..field_at + INDEX_LEN_FIELD as usize]
            .try_into()
            .map_err(|_| Error::LTXCorrupted)?,
    );
    let index_start = (size - footer)
        .checked_sub(index_len)
        .ok_or(Error::LTXCorrupted)?;
    let read_from = index_start.max(tail_start);
    tail.truncate(field_at);
    // A copy of its own size: a whole plan of tails can wait for its turn.
    let read = tail[(read_from - tail_start) as usize..].to_vec();
    Ok(IndexTail {
        unread: index_start..read_from,
        read,
    })
}

async fn read_exactly<C: ReplicaClient>(
    client: &C,
    info: &FileInfo,
    offset: u64,
    len: u64,
) -> Result<Vec<u8>> {
    let bytes = client
        .read_range(info.level, info.min_txid, info.max_txid, offset, len)
        .await?;
    if bytes.len() as u64 != len {
        return Err(Error::LTXCorrupted);
    }
    Ok(bytes)
}

/// Where one page's frame lives: the object of the plan that holds it and the
/// byte range of its frame within that object. A database has one of these for
/// each page, so it is 16 bytes. A frame is never empty: the size 0 says that
/// no object has the page.
#[derive(Debug, Clone, Copy, Default)]
struct PageLocator {
    offset: u64,
    size: u32,
    object: u32,
}

/// An immutable per-activation view of a restore cut: which object serves each
/// page, plus the page size and the database's page count at the cut. Built
/// once from a plan and never updated in place, so a faulted page always comes
/// from the pinned cut even as newer objects land.
#[derive(Debug)]
pub struct PageMap {
    pub page_size: u32,
    pub commit: u32,
    /// The plan.
    objects: Vec<FileInfo>,
    /// The pages `1..=commit`, in their order.
    pages: Vec<PageLocator>,
}

/// Builds a page map over a restore `plan` (as [`crate::replica::calc_restore_plan`]
/// returns it, oldest object first) without downloading the objects. It reads
/// each object's page index and enters its pages, so a later object in the
/// chain overrides an earlier one — last-writer-wins, the newest version of
/// each page. The page size and commit come from the newest object's header.
///
/// An index goes into the map as it arrives, so the build needs little more than
/// the map: [`INDEX_FETCH_CONCURRENCY`] tails and one [`INDEX_WINDOW_BYTES`].
pub async fn build_page_map<C: ReplicaClient>(client: &C, plan: &[FileInfo]) -> Result<PageMap> {
    let newest = plan.last().ok_or(Error::TxNotAvailable)?;
    // The indexes are independent reads, so fetch them concurrently; a whale's
    // plan of two dozen objects otherwise costs a round-trip each, in
    // series, on the activation path. `buffered` keeps plan order for the
    // last-writer-wins insertion below.
    let header_bytes = client
        .read_range(
            newest.level,
            newest.min_txid,
            newest.max_txid,
            0,
            HEADER_SIZE as u64,
        )
        .await?;
    let header = Header::parse(&header_bytes)?;
    let mut map = PageMap {
        page_size: header.page_size,
        commit: header.commit,
        objects: plan.to_vec(),
        pages: Vec::new(),
    };
    // The count comes from the bucket, so a wrong one must not end the process.
    map.pages
        .try_reserve_exact(header.commit as usize)
        .map_err(|error| Error::Other(format!("map of {} pages: {error}", header.commit).into()))?;
    map.pages
        .resize(header.commit as usize, PageLocator::default());
    // Built as a Vec first: a closure held inside this future's state would
    // make it higher-ranked over the plan's borrow and unspawnable.
    let fetches: Vec<_> = plan
        .iter()
        .map(|info| fetch_index_tail(client, info))
        .collect();
    let mut tails = futures_util::stream::iter(fetches).buffered(INDEX_FETCH_CONCURRENCY);
    let mut planned = plan.iter().zip(0..);
    while let Some(tail) = tails.next().await {
        let (info, object) = planned.next().expect("one index per planned object");
        let IndexTail { unread, read } = tail?;
        let mut index = PageIndexDecoder::default();
        let mut at = unread.start;
        while at < unread.end {
            let len = INDEX_WINDOW_BYTES.min(unread.end - at);
            let window = read_exactly(client, info, at, len).await?;
            index.feed(&window, |pgno, offset, size| {
                map.enter(pgno, offset, size, object)
            })?;
            at += len;
        }
        index.feed(&read, |pgno, offset, size| {
            map.enter(pgno, offset, size, object)
        })?;
        index.finish(|pgno, offset, size| map.enter(pgno, offset, size, object))?;
    }
    Ok(map)
}

impl PageMap {
    /// An older object can hold pages past the newest commit (the database
    /// shrank since); they are not part of the cut.
    fn enter(&mut self, pgno: u32, offset: u64, size: u32, object: u32) {
        if let Some(page) = self.pages.get_mut(pgno as usize - 1) {
            *page = PageLocator {
                offset,
                size,
                object,
            };
        }
    }

    fn locate(&self, pgno: u32) -> Option<PageLocator> {
        let at = (pgno as usize).checked_sub(1)?;
        self.pages.get(at).copied().filter(|page| page.size > 0)
    }

    /// Serves one page: range-reads its frame from the object the map points to
    /// and decodes it. `None` when the cut has no such page (a page above the
    /// commit, or one never written).
    pub async fn read_page<C: ReplicaClient>(
        &self,
        client: &C,
        pgno: u32,
    ) -> Result<Option<Vec<u8>>> {
        let Some(loc) = self.locate(pgno) else {
            return Ok(None);
        };
        let info = &self.objects[loc.object as usize];
        let frame = client
            .read_range(
                info.level,
                info.min_txid,
                info.max_txid,
                loc.offset,
                u64::from(loc.size),
            )
            .await?;
        Ok(Some(decode_page_frame_of(
            &frame,
            self.page_size as usize,
            pgno,
        )?))
    }

    /// The VFS fault path, on whatever thread SQLite called `xRead` from:
    /// `pgno`'s page plus its run (see [`READAHEAD_BYTES`]), in one ranged
    /// read of the object that holds them. Empty when the cut has no such
    /// page; otherwise the first entry is `pgno`.
    pub fn read_run_sync(
        &self,
        reader: &dyn RangeReader,
        pgno: u32,
        max_bytes: u64,
    ) -> Result<Vec<(u32, Vec<u8>)>> {
        let Some(first) = self.locate(pgno) else {
            return Ok(Vec::new());
        };
        // The cap is in decoded page bytes: frames are LZ4-compressed, and a
        // cap on frame bytes let one fault of a compressible file bring the
        // whole database (a 13MB fixture in a single 1MiB "run").
        let max_pages = (max_bytes / u64::from(self.page_size)).max(1) as u32;
        let frame_end = |page: PageLocator| {
            let end = page.offset.checked_add(u64::from(page.size));
            end.ok_or(Error::LTXCorrupted)
        };
        let mut end = frame_end(first)?;
        let mut last = pgno;
        while let Some(next) = last.checked_add(1).and_then(|next| self.locate(next)) {
            let adjacent = next.object == first.object && next.offset == end;
            if !adjacent || last + 1 - pgno >= max_pages {
                break;
            }
            end = frame_end(next)?;
            last += 1;
        }
        let info = &self.objects[first.object as usize];
        let bytes = reader.read_range(info, first.offset, end - first.offset)?;
        let mut run = Vec::with_capacity((last - pgno + 1) as usize);
        let mut at = 0;
        if (bytes.len() as u64) < end - first.offset {
            return Err(Error::LTXCorrupted);
        }
        for pgno_ in pgno..=last {
            let size = self.pages[pgno_ as usize - 1].size as usize;
            let page = decode_page_frame_of(&bytes[at..at + size], self.page_size as usize, pgno_)?;
            run.push((pgno_, page));
            at += size;
        }
        Ok(run)
    }
}

/// The background fill reads the objects from their beginning to their end, and not
/// the tree: nobody waits for one of its pages, so it can take them as they lie.
impl PageMap {
    /// The pages of the cut in the order in which the objects have them. The newest
    /// objects come first, because what was written last is often read next, and so
    /// are the interior pages, which every write touches.
    fn by_object(&self) -> Vec<u32> {
        let located = (1..=self.commit).filter(|pgno| self.locate(*pgno).is_some());
        let mut pages: Vec<u32> = located.collect();
        self.sort_by_object(&mut pages);
        pages
    }

    fn sort_by_object(&self, pages: &mut [u32]) {
        pages.sort_unstable_by_key(|pgno| {
            let page = self.locate(*pgno).unwrap_or_default();
            (std::cmp::Reverse(page.object), page.offset)
        });
    }

    /// How many of `pages`, which are in the order of [`Self::by_object`], one read
    /// brings.
    fn part(&self, pages: &[u32]) -> usize {
        let Some(first) = pages.first().and_then(|pgno| self.locate(*pgno)) else {
            return 0;
        };
        let end = |page: PageLocator| page.offset.saturating_add(u64::from(page.size));
        let most = (FILL_PART_DECODED_BYTES / u64::from(self.page_size)).max(1) as usize;
        let mut last = first;
        let more = pages[1..].iter().take(most - 1).take_while(|pgno| {
            let Some(next) = self.locate(**pgno) else {
                return false;
            };
            let joins = next.object == first.object
                && next.offset >= end(last)
                && next.offset - end(last) <= FILL_GAP_BYTES
                && end(next) - first.offset <= FILL_PART_BYTES;
            last = next;
            joins
        });
        1 + more.count()
    }

    /// Reads the pages of one [`Self::part`].
    fn read_part(&self, reader: &dyn RangeReader, pages: &[u32]) -> Result<Vec<(u32, Vec<u8>)>> {
        let located = |pgno: &u32| self.locate(*pgno).ok_or(Error::LTXCorrupted);
        let (Some(first), Some(last)) = (pages.first(), pages.last()) else {
            return Ok(Vec::new());
        };
        let (first, last) = (located(first)?, located(last)?);
        let len = (last.offset.checked_add(u64::from(last.size)))
            .and_then(|end| end.checked_sub(first.offset))
            .ok_or(Error::LTXCorrupted)?;
        let info = &self.objects[first.object as usize];
        let bytes = reader.read_range(info, first.offset, len)?;
        let page = |pgno: &u32| {
            let page = located(pgno)?;
            let at = (page.offset - first.offset) as usize;
            let frame = bytes.get(at..at + page.size as usize);
            let frame = frame.ok_or(Error::LTXCorrupted)?;
            Ok((
                *pgno,
                decode_page_frame_of(frame, self.page_size as usize, *pgno)?,
            ))
        };
        pages.iter().map(page).collect()
    }
}

/// A blocking ranged read of one replica object: the fault path's I/O.
///
/// SQLite's `xRead` is synchronous and runs on whichever thread entered the
/// connection — a blocking thread for the managed Db, but a tokio task's
/// thread for the actor's own queries, since isolates are entered from tasks.
/// Every bridge from that thread into the async client failed in one context
/// (`block_on` on a worker, `block_in_place` on a current-thread runtime, a
/// same-runtime spawn stuck in the worker's LIFO slot). So the fault path does
/// its own I/O on the calling thread with a plain socket and never touches a
/// runtime, which is correct from any thread by construction.
pub trait RangeReader: Send + Sync {
    /// `len` bytes of `info`'s object starting at `offset`.
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> Result<Vec<u8>>;
}

/// A [`RangeReader`] over the file replica layout (`ltx_file_path`).
pub struct FileRangeReader {
    root: String,
}

impl FileRangeReader {
    pub fn new(root: impl Into<String>) -> Self {
        Self { root: root.into() }
    }
}

// The file replica is a development and test backend, not node storage:
// it reads the same directory the file client writes with tokio::fs, outside
// the injected node filesystem the lint guards.
#[allow(clippy::disallowed_methods)]
impl RangeReader for FileRangeReader {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> Result<Vec<u8>> {
        let path = ltx_file_path(&self.root, info.level as u32, info.min_txid, info.max_txid);
        let mut file = std::fs::File::open(path)?;
        file.seek(std::io::SeekFrom::Start(offset))?;
        let mut out = vec![0; len as usize];
        file.read_exact(&mut out)?;
        Ok(out)
    }
}

/// Children a fault should bring along, read off the faulted page's b-tree
/// structure. Round-trips are the whole cost of a fault (a 4KiB and a 1MiB
/// range cost about the same), and SQLite asks for pages one at a time, so
/// the only way below one round-trip per page is to read the structure: an
/// interior page names every child. Fetching the children concurrently makes
/// a scan cost one round per tree level instead of one per leaf. A misparse
/// can only waste bytes: every served page still comes from the map.
///
/// A leaf's overflow chains are deliberately not here: a chain is stored as
/// a run, so the sequential walk SQLite does gets it in one read after the
/// first overflow fault, while fetching every cell's chain at the leaf fault
/// pulls the neighbours' megabytes for a single-row read.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Prefetch {
    /// Child pages of an interior page, in cell order.
    pub children: Vec<u32>,
}

/// What a scan fetches ahead of a fault on a child page, in decoded bytes, at its
/// second fault and at most. It doubles while the faults go on along the tree in page
/// order. A point read pays for none of it.
const SCAN_AHEAD_FIRST_BYTES: u64 = 256 * 1024;
const SCAN_AHEAD_BYTES: u64 = 1024 * 1024;

/// What one fault brings at most: a run, and what a scan fetches ahead of it.
pub(crate) const FAULT_BYTES: u64 = READAHEAD_BYTES + SCAN_AHEAD_BYTES;

/// Concurrent range reads while fetching ahead. The client keeps as many connections
/// open: a new one costs more time than the read, and most of the CPU.
pub(crate) const PREFETCH_WORKERS: usize = 16;

/// Parses a decoded b-tree page for what to prefetch; page 1 carries the
/// 100-byte file header. Anything malformed yields an empty plan.
pub fn prefetch_plan(pgno: u32, page: &[u8]) -> Prefetch {
    let mut plan = Prefetch::default();
    let base = if pgno == 1 { 100 } else { 0 };
    let Some(head) = page.get(base..base + 12) else {
        return plan;
    };
    // 0x05 interior table, 0x02 interior index; leaves have no children.
    if head[0] != 0x05 && head[0] != 0x02 {
        return plan;
    }
    let cells = u16::from_be_bytes([head[3], head[4]]) as usize;
    let ptrs = base + 12;
    for i in 0..cells {
        let Some(at) = page.get(ptrs + 2 * i..ptrs + 2 * i + 2) else {
            break;
        };
        let at = u16::from_be_bytes([at[0], at[1]]) as usize;
        let Some(child) = page.get(at..at + 4) else {
            break;
        };
        plan.children
            .push(u32::from_be_bytes([child[0], child[1], child[2], child[3]]));
    }
    plan.children
        .push(u32::from_be_bytes([head[8], head[9], head[10], head[11]]));
    plan
}

/// A synchronous page reader over a [`PageMap`] for the paged SQLite VFS:
/// the pinned cut's map plus a blocking [`RangeReader`] for its objects.
///
/// celld's VFS faults a missing page into a local sparse main-db file, so
/// SQLite then runs entirely normally over that file (WAL, page-1 writes,
/// checkpoint) and the local file is the cache. This source therefore holds no
/// cache and does not rewrite page 1: it just serves the pinned cut's bytes for
/// a page the local file does not have yet.
pub struct PageSource {
    map: PageMap,
    reader: Box<dyn RangeReader>,
    /// B-tree child pages named by an interior page this source has decoded
    /// and not yet delivered: a fault on one fetches it alone, and a fault that
    /// continues along the tree looks ahead (see
    /// [`PageSource::read_run_blocking`]).
    scan: Mutex<Scan>,
    /// Faults served: every `read_run_blocking`. The fill has none.
    faults: std::sync::atomic::AtomicU64,
}

/// The ways of the requests through the b-trees. Each interior page keeps its own
/// place: the tables of a database lie among each other, and a statement can walk
/// several at once.
#[derive(Default)]
struct Scan {
    /// The interior page that named a page which has not come yet.
    parent_of: HashMap<u32, u32>,
    parents: HashMap<u32, Parent>,
    /// What a scan fetched ahead at last when its interior page came to an end. The
    /// next one goes on from there.
    goes_on: Option<u64>,
}

struct Parent {
    /// In the order of the tree.
    children: Vec<u32>,
    /// The child that faulted last, and the bytes fetched ahead of it.
    last: Option<usize>,
    ahead: u64,
}

impl Scan {
    /// The page came, and names its children if it is an interior one. One that does not
    /// stay in the file will be asked for again.
    fn came(&mut self, pgno: u32, page: &[u8], stays: bool) {
        if stays {
            self.parent_of.remove(&pgno);
        }
        let children = prefetch_plan(pgno, page).children;
        if children.is_empty() || self.parents.contains_key(&pgno) {
            return;
        }
        self.parent_of
            .extend(children.iter().map(|child| (*child, pgno)));
        let parent = Parent {
            children,
            last: None,
            ahead: 0,
        };
        self.parents.insert(pgno, parent);
    }

    /// What to fetch with the fault of `pgno`: `None` when no interior page has named
    /// it, else the children that a scan needs next.
    fn fault(
        &mut self,
        pgno: u32,
        page_size: u64,
        lacks: &dyn Fn(u32) -> bool,
    ) -> Option<Vec<u32>> {
        let above = *self.parent_of.get(&pgno)?;
        let Some(parent) = self.parents.get_mut(&above) else {
            return Some(Vec::new());
        };
        let children = &parent.children;
        let Some(at) = children.iter().position(|child| *child == pgno) else {
            return Some(Vec::new());
        };
        // A child behind the last one begins another walk: pages that did not stay in the
        // file come again.
        let last = parent.last.filter(|last| *last < at);
        // A child that the file has does not fault, so the way leads over it.
        let from = last.map_or(0, |last| last + 1);
        let next = !children[from..at].iter().any(|child| lacks(*child));
        let before = match last {
            Some(_) => Some(parent.ahead),
            None => self.goes_on,
        };
        parent.last = Some(at);
        parent.ahead = match before.filter(|_| next) {
            Some(ahead) => (ahead * 2).clamp(SCAN_AHEAD_FIRST_BYTES, SCAN_AHEAD_BYTES),
            None => 0,
        };
        let most = parent.ahead.div_ceil(page_size) as usize;
        let mut wanted = children[at + 1..].iter().filter(|child| lacks(**child));
        let ahead: Vec<u32> = wanted.by_ref().take(most).copied().collect();
        self.goes_on = None;
        if parent.ahead > 0 && wanted.next().is_none() {
            self.goes_on = Some(parent.ahead);
        }
        Some(ahead)
    }
}

impl PageSource {
    pub fn new(map: PageMap, reader: Box<dyn RangeReader>) -> Self {
        Self {
            map,
            reader,
            scan: Mutex::new(Scan::default()),
            faults: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Faults served so far. A hydrated cell's reads leave it unchanged.
    pub fn faults(&self) -> u64 {
        self.faults.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The memory of the map, which has an entry for each page.
    pub fn memory_bytes(&self) -> u64 {
        (self.map.pages.len() * std::mem::size_of::<PageLocator>()) as u64
    }

    /// The database page size at the pinned cut.
    pub fn page_size(&self) -> u32 {
        self.map.page_size
    }

    /// The database's page count at the pinned cut. The VFS sizes the local file
    /// to `page_size * commit`.
    pub fn commit(&self) -> u32 {
        self.map.commit
    }

    /// See [`PageMap::by_object`].
    pub fn by_object(&self) -> Vec<u32> {
        self.map.by_object()
    }

    /// See [`PageMap::part`].
    pub fn part(&self, pages: &[u32]) -> usize {
        self.map.part(pages)
    }

    /// Reads one part on the calling thread. It leaves the tree alone that the
    /// faults of the requests follow.
    pub fn read_part_blocking(&self, pages: &[u32]) -> Result<Vec<(u32, Vec<u8>)>> {
        self.map.read_part(&*self.reader, pages)
    }

    /// Reads `pgno`'s run on the calling thread ([`PageMap::read_run_sync`]),
    /// then what the faulted page's structure says comes next
    /// ([`prefetch_plan`]), concurrently: every page returned is hydrated by
    /// the VFS, so a scan or a big-row read pays one round-trip per level.
    /// `lacks` says which pages the local file does not have, and `stay` whether it gets
    /// those that come.
    pub fn read_run_blocking(
        &self,
        pgno: u32,
        lacks: &dyn Fn(u32) -> bool,
        stay: bool,
    ) -> Result<Vec<(u32, Vec<u8>)>> {
        self.faults
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let page = u64::from(self.map.page_size);
        // A page an interior page named is a b-tree child. Its run is its
        // neighbours in page order — for a leaf of a big-row table, the rows'
        // overflow chains, megabytes a scan never reads (the whale's
        // count(*) faulted 700 MB). Fetch it alone. When the fault continues
        // along the tree (the file has every child between it and the last one),
        // it is a scan: bring the next children with it, a window at a time.
        // A point read walks one path, so it never looks ahead: its cost
        // stays one request per level.
        let ahead = self.scan.lock().unwrap().fault(pgno, page, lacks);
        let mut run = self.map.read_run_sync(
            &*self.reader,
            pgno,
            if ahead.is_some() {
                page
            } else {
                READAHEAD_BYTES
            },
        )?;
        if run.is_empty() {
            return Ok(run);
        }
        if let Some(wanted) = ahead.filter(|w| !w.is_empty()) {
            // A child that a failed request did not bring faults by itself.
            run.extend(self.read_ahead(&wanted));
        }
        let mut scan = self.scan.lock().unwrap();
        for (p, page) in &run {
            scan.came(*p, page, stay);
        }
        Ok(run)
    }

    /// Reads the pages that lie together in an object with one request, and several
    /// of these at once. What a failed request should have brought is left out.
    fn read_ahead(&self, wanted: &[u32]) -> Vec<(u32, Vec<u8>)> {
        let mut wanted = wanted.to_vec();
        self.map.sort_by_object(&mut wanted);
        let mut parts = Vec::new();
        let mut rest = &wanted[..];
        while !rest.is_empty() {
            let (part, others) = rest.split_at(self.map.part(rest).max(1));
            parts.push(part);
            rest = others;
        }
        let next = std::sync::atomic::AtomicUsize::new(0);
        let work = || {
            let mut pages = Vec::new();
            while let Some(part) =
                parts.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
            {
                pages.extend(self.read_part_blocking(part).unwrap_or_default());
            }
            pages
        };
        std::thread::scope(|scope| {
            let others: Vec<_> = (1..parts.len().min(PREFETCH_WORKERS))
                .map(|_| scope.spawn(work))
                .collect();
            let mut pages = work();
            for other in others {
                pages.extend(other.join().unwrap_or_default());
            }
            pages
        })
    }

    /// Reads one page on the calling thread. `None` when the cut has no such
    /// page.
    pub fn read_page_blocking(&self, pgno: u32) -> Result<Option<Vec<u8>>> {
        Ok(self
            .read_run_blocking(pgno, &|_| true, true)?
            .into_iter()
            .next()
            .map(|(_, page)| page))
    }
}

/// Routes a fault to the epoch that holds the object, by the object's first
/// txid, as [`crate::client::epochs::EpochChain`] routes the async reads.
pub struct EpochChainReader {
    spans: Vec<(TXID, Box<dyn RangeReader>)>,
}

impl EpochChainReader {
    /// `spans` ascending by the first txid each reader serves.
    pub fn new(spans: Vec<(TXID, Box<dyn RangeReader>)>) -> Self {
        assert!(!spans.is_empty(), "an epoch chain has a span");
        Self { spans }
    }
}

impl RangeReader for EpochChainReader {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> Result<Vec<u8>> {
        let (_, reader) = self
            .spans
            .iter()
            .rev()
            .find(|(lo, _)| *lo <= info.min_txid)
            .unwrap_or(&self.spans[0]);
        reader.read_range(info, offset, len)
    }
}
