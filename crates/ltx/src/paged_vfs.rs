//! paged_vfs.rs — a SQLite VFS that faults main-db pages in from the bucket.
//!
//! The fault-in model of paged restore. The main db is a real local file
//! that starts sparse, sized to the pinned cut. On a read of a page the
//! local file does not hold yet, the VFS fetches that page's run from the
//! bucket ([`PageSource`]), writes it into the local file, then lets SQLite
//! read it normally. SQLite otherwise runs as usual over the local file —
//! WAL, page-1 writes, checkpoint — and faulting is hydration.
//!
//! It is a thin wrapper over a base VFS (the host's named VFS, or SQLite's
//! default): every method forwards, except the main db's `xRead`, which
//! faults first, `xWrite` and `xTruncate`, which keep the hydration set
//! honest, and `xOpen`, which sizes the sparse file. The invariants:
//!
//! - One registration serves one database. The hydration set is per
//!   registration, shared by every connection to that file, so a checkpoint
//!   or an earlier fault by one connection is never overwritten by another
//!   connection re-faulting the older cut page.
//! - A page is faulted at most once, and only when the local file does not
//!   hold newer bytes: a page a connection wrote (a checkpoint) is marked
//!   hydrated, and a run that arrives with a fault only fills pages not yet
//!   hydrated.
//! - A page past the commit is not in the cut, and never faults.
//! - The cut ends where the database was ever truncated. The pages above are
//!   of the past: a database that grows again writes them itself, and no fault
//!   that is under way, run or background fill brings the old ones back.
//! - A disk without room to spare gets no page of a fault. SQLite reads it from
//!   memory ([`Beside`]), and only as long as the file lacks it.
//! - A registration serves one file, the cell's database; any other main
//!   database opened by its name is a plain file, so no second sparse view
//!   can mark the cell's hydration set for bytes the cell never received.
//! - The fault runs on the calling thread and touches no runtime; a failure
//!   surfaces to SQLite as `SQLITE_IOERR_READ` on that read.
//! - Unregistering frees the registration; open files keep their own
//!   references to the reader and the hydration set, and SQLite opens
//!   nothing new through an unregistered VFS.

use crate::ltx::lock_pgno;
use crate::paged::{PageSource, FAULT_BYTES, FILL_PART_DECODED_BYTES};
use rusqlite::ffi;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::{c_void, CStr, CString};
use std::os::raw::{c_char, c_int};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

/// Type-erased page reader so one VFS registration can serve any client type.
pub trait PageReader: Send + Sync {
    fn page_size(&self) -> u32;
    fn commit(&self) -> u32;
    /// The cut's bytes for `pgno` and the pages stored right after it that
    /// came along in the same read (first entry is `pgno`); empty if the cut
    /// has no such page.
    fn read_run(&self, pgno: u32) -> crate::error::Result<Vec<(u32, Vec<u8>)>>;
    /// [`Self::read_run`], for a reader that fetches more than the run ahead. `lacks`
    /// says which pages the local file does not have, and `stay` whether it gets those
    /// that come.
    fn read_ahead(
        &self,
        pgno: u32,
        _lacks: &dyn Fn(u32) -> bool,
        _stay: bool,
    ) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        self.read_run(pgno)
    }
    /// The pages of the cut in the order in which the background fill reads them.
    fn by_object(&self) -> Vec<u32> {
        (1..=self.commit()).collect()
    }
    /// How many of `pages`, in that order, [`Self::read_part`] takes at once.
    fn part(&self, pages: &[u32]) -> usize {
        pages.len().min(1)
    }
    /// The cut's bytes for the pages of one part.
    fn read_part(&self, pages: &[u32]) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        let mut part = Vec::with_capacity(pages.len());
        for pgno in pages {
            part.extend(self.read_run(*pgno)?.into_iter().take(1));
        }
        Ok(part)
    }
    /// Faults served so far, for the hydration count.
    fn faults(&self) -> u64 {
        0
    }
    /// The memory that the reader holds for as long as it lives.
    fn memory_bytes(&self) -> u64 {
        0
    }
}

impl PageReader for PageSource {
    fn page_size(&self) -> u32 {
        PageSource::page_size(self)
    }
    fn commit(&self) -> u32 {
        PageSource::commit(self)
    }
    fn read_run(&self, pgno: u32) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        self.read_run_blocking(pgno, &|_| true, true)
    }
    fn read_ahead(
        &self,
        pgno: u32,
        lacks: &dyn Fn(u32) -> bool,
        stay: bool,
    ) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        self.read_run_blocking(pgno, lacks, stay)
    }
    fn by_object(&self) -> Vec<u32> {
        PageSource::by_object(self)
    }
    fn part(&self, pages: &[u32]) -> usize {
        PageSource::part(self, pages)
    }
    fn read_part(&self, pages: &[u32]) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        self.read_part_blocking(pages)
    }
    fn faults(&self) -> u64 {
        PageSource::faults(self)
    }
    fn memory_bytes(&self) -> u64 {
        PageSource::memory_bytes(self)
    }
}

/// Where the pages of faults stay when the disk has no room to spare for them. All paged
/// databases of a node share it. Like this a scan of a database that is larger than the
/// disk still finds the neighbours that came along with a page.
pub struct Beside {
    /// Whether the disk can take so many bytes.
    has_room: Box<dyn Fn(u64) -> bool + Send + Sync>,
    /// The memory for the pages. What one fault brought stays in any case. 0 gives every
    /// page to the disk that it takes, and keeps none.
    memory: u64,
    next_cut: std::sync::atomic::AtomicU64,
    /// Whether a request was here since the last [`Self::rest`].
    used: std::sync::atomic::AtomicBool,
    pages: Mutex<PagesInMemory>,
}

#[derive(Default)]
struct PagesInMemory {
    /// By the cut and the page.
    pages: HashMap<(u64, u32), Vec<u8>>,
    /// The oldest first.
    order: VecDeque<(u64, u32)>,
    bytes: u64,
}

impl Beside {
    pub fn new(memory: u64, has_room: impl Fn(u64) -> bool + Send + Sync + 'static) -> Self {
        Self {
            has_room: Box::new(has_room),
            memory,
            next_cut: Default::default(),
            used: Default::default(),
            pages: Default::default(),
        }
    }

    fn has_room(&self) -> bool {
        self.memory == 0 || (self.has_room)(FAULT_BYTES)
    }

    /// Give the memory back when the disk has room again, or when no request was here since
    /// the last call. The node calls this again and again.
    pub fn rest(&self) {
        let used = self.used.swap(false, Ordering::Relaxed);
        if self.bytes() > 0 && (!used || self.has_room()) {
            *self.pages.lock().unwrap() = Default::default();
        }
    }

    /// The bytes of the pages in memory.
    pub fn bytes(&self) -> u64 {
        self.pages.lock().unwrap().bytes
    }
}

impl PagesInMemory {
    fn keep(&mut self, cut: u64, pages: Vec<(u32, Vec<u8>)>, most: u64) {
        let came: u64 = pages.iter().map(|(_, page)| page.len() as u64).sum();
        while self.bytes + came > most {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.bytes -= self
                .pages
                .remove(&oldest)
                .map_or(0, |page| page.len() as u64);
        }
        for (pgno, page) in pages {
            let bytes = page.len() as u64;
            if self.pages.insert((cut, pgno), page).is_none() {
                self.order.push_back((cut, pgno));
                self.bytes += bytes;
            }
        }
    }

    fn forget(&mut self, cut: u64) {
        self.order.retain(|(of, _)| *of != cut);
        self.pages.retain(|(of, _), _| *of != cut);
        self.bytes = self.pages.values().map(|page| page.len() as u64).sum();
    }
}

/// The part of one cut in [`Beside`].
#[derive(Clone)]
struct OfCut {
    beside: Arc<Beside>,
    cut: u64,
}

impl OfCut {
    fn new(beside: Arc<Beside>) -> Self {
        let cut = beside.next_cut.fetch_add(1, Ordering::Relaxed);
        Self { beside, cut }
    }

    fn has(&self, pgno: u32) -> bool {
        let pages = self.beside.pages.lock().unwrap();
        pages.pages.contains_key(&(self.cut, pgno))
    }

    /// Copies what the page has from `at` on into `out`. False if it is not here.
    fn read(&self, pgno: u32, at: usize, out: &mut [u8]) -> bool {
        let pages = self.beside.pages.lock().unwrap();
        let page = pages.pages.get(&(self.cut, pgno));
        let bytes = page.and_then(|page| page.get(at..at + out.len()));
        self.beside.used.store(true, Ordering::Relaxed);
        bytes.map(|bytes| out.copy_from_slice(bytes)).is_some()
    }

    fn keep(&self, pages: Vec<(u32, Vec<u8>)>) {
        if self.beside.memory == 0 {
            return;
        }
        self.beside.used.store(true, Ordering::Relaxed);
        let mut held = self.beside.pages.lock().unwrap();
        held.keep(self.cut, pages, self.beside.memory);
    }

    fn forget(&self) {
        self.beside.pages.lock().unwrap().forget(self.cut);
    }
}

/// Which pages of the cut the local file does not hold yet.
struct Hydrated {
    /// One bit for each page of the cut that the file holds.
    held: Vec<u64>,
    /// The number of these bits.
    count: u32,
    /// The last page that the cut still has.
    end: u32,
    lock: u32,
}

impl Hydrated {
    fn new(commit: u32, page_size: u32) -> Self {
        Self {
            held: vec![0; (commit as usize).div_ceil(64)],
            count: 0,
            end: commit,
            lock: lock_pgno(page_size),
        }
    }

    fn bit(pgno: u32) -> (usize, u64) {
        let at = pgno as usize - 1;
        (at / 64, 1 << (at % 64))
    }

    /// Whether the cut has something for this page that the file lacks.
    fn lacks(&self, pgno: u32) -> bool {
        let (word, bit) = Self::bit(pgno);
        pgno <= self.end && pgno != self.lock && self.held[word] & bit == 0
    }

    fn insert(&mut self, pgno: u32) {
        if self.lacks(pgno) {
            let (word, bit) = Self::bit(pgno);
            self.held[word] |= bit;
            self.count += 1;
        }
    }

    /// The database has no pages above `end` now.
    fn truncate(&mut self, end: u32) {
        while self.end > end {
            let (word, bit) = Self::bit(self.end);
            if self.held[word] & bit != 0 {
                self.held[word] &= !bit;
                self.count -= 1;
            }
            self.end -= 1;
        }
    }

    fn total(&self) -> u32 {
        self.end - u32::from(self.lock <= self.end)
    }
}

/// Per-registration state, hung off the VFS `pAppData`.
struct VfsAppData {
    base: *mut ffi::sqlite3_vfs,
    /// The cell's database, as the base VFS spells it: the one file the
    /// registration serves.
    path: CString,
    reader: Arc<dyn PageReader>,
    /// The users of this registration: its name, each [`Registration`] and
    /// each open file. SQLite holds a plain pointer to the VFS: the pager's
    /// close deletes the WAL through `xDelete`, which reads `pAppData`. The last
    /// user frees it. It is one count, so exactly one user finds itself the last.
    users: std::sync::atomic::AtomicUsize,
    /// Pages whose newest bytes the local main-db file already holds, shared
    /// by every connection opened through this registration. Per-connection
    /// sets would let a later connection re-fault the older cut page over a
    /// page another connection already checkpointed — silent data rollback.
    /// One registration serves one database, so registration scope is
    /// database scope.
    hydrated: Arc<Mutex<Hydrated>>,
    beside: OfCut,
}

/// Our `sqlite3_file` subclass: SQLite reads `methods` (first field); the rest is
/// ours. `base` is the underlying VFS's file; `state` its fault-in bookkeeping.
#[repr(C)]
struct PagedFile {
    methods: *const ffi::sqlite3_io_methods,
    base: *mut ffi::sqlite3_file,
    state: *mut FileState,
}

struct FileState {
    /// The registration, for the open-file count (see [`VfsAppData::users`]).
    vfs: *mut ffi::sqlite3_vfs,
    /// `Some` only for the main db; other files (WAL, journal) forward untouched.
    reader: Option<Arc<dyn PageReader>>,
    /// The registration's shared hydration set (see [`VfsAppData::hydrated`]).
    hydrated: Arc<Mutex<Hydrated>>,
    beside: OfCut,
    page_size: u32,
}

unsafe fn base_vfs(vfs: *mut ffi::sqlite3_vfs) -> *mut ffi::sqlite3_vfs {
    (*((*vfs).pAppData as *mut VfsAppData)).base
}

unsafe fn base_methods(file: *mut ffi::sqlite3_file) -> *const ffi::sqlite3_io_methods {
    let paged = file as *mut PagedFile;
    (*(*paged).base).pMethods
}

// ── file methods ────────────────────────────────────────────────────────────

/// A panic here would unwind across `extern "C"` and abort the process; the
/// fault path spawns threads and locks a mutex, both of which can panic.
/// It is an I/O error to the query instead.
unsafe extern "C" fn x_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        x_read_inner(file, buf, amt, ofst)
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

unsafe fn x_read_inner(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if let Some(reader) = &state.reader {
        let ps = state.page_size.max(1) as i64;
        let pgno = (ofst / ps) as u32 + 1;
        let end = i64::from(pgno) * ps;
        if ofst + i64::from(amt) > end {
            // SQLite reads within a page. Any other caller gets page by page.
            let head = (end - ofst) as c_int;
            let rc = x_read_inner(file, buf, head, ofst);
            if rc != ffi::SQLITE_OK && rc != ffi::SQLITE_IOERR_SHORT_READ {
                return rc;
            }
            let rest = buf.cast::<u8>().add(head as usize).cast();
            return x_read_inner(file, rest, amt - head, end);
        }
        let out = std::slice::from_raw_parts_mut(buf.cast::<u8>(), amt as usize);
        match bring(file, state, &**reader, pgno, (ofst % ps) as usize, out) {
            Ok(Brought::InFile) => {}
            Ok(Brought::InMemory) => return ffi::SQLITE_OK,
            Err(rc) => return rc,
        }
    }
    let read = (*base_methods(file)).xRead.unwrap();
    read((*paged).base, buf, amt, ofst)
}

enum Brought {
    /// The local file has the page.
    InFile,
    /// The disk has no room for it, and `out` has what was asked for.
    InMemory,
}

/// Bring page `pgno` of the cut, unless the local file has a newer one. `out` is for
/// what the page has from `at` on.
unsafe fn bring(
    file: *mut ffi::sqlite3_file,
    state: &FileState,
    reader: &dyn PageReader,
    pgno: u32,
    at: usize,
    out: &mut [u8],
) -> Result<Brought, c_int> {
    {
        // A page that a checkpoint has written, or that the database has cut off, is not
        // lacking. So what is in memory of it is never read, and the lock is held over both.
        let hydrated = state.hydrated.lock().unwrap();
        if !hydrated.lacks(pgno) {
            return Ok(Brought::InFile);
        }
        if state.beside.read(pgno, at, out) {
            return Ok(Brought::InMemory);
        }
    }
    // The fetch runs without the lock, so a fault by one connection
    // never stalls another's read of a hydrated page, and a
    // background hydration step never stalls a foreground fault.
    // Two faults of one run both fetch; the loser writes nothing.
    let lacks = |pgno| state.hydrated.lock().unwrap().lacks(pgno) && !state.beside.has(pgno);
    let room = state.beside.beside.has_room();
    let run = match reader.read_ahead(pgno, &lacks, room) {
        Ok(run) => run,
        // The fill can complete while this fetch is in flight, and
        // then the owner's epoch GC may delete the objects the fetch
        // reads. The page is in the local file by then; read it there
        // instead of failing the query.
        Err(_) if !state.hydrated.lock().unwrap().lacks(pgno) => return Ok(Brought::InFile),
        Err(error) => {
            // SQLite tells the request no more than "disk I/O error".
            let app = &*((*state.vfs).pAppData as *mut VfsAppData);
            tracing::warn!(
                event = "paged_read_failed",
                database = %app.path.to_string_lossy(),
                pgno,
                %error,
                "a page of a paged database could not be read from the bucket"
            );
            return Err(ffi::SQLITE_IOERR_READ);
        }
    };
    let mut hydrated = state.hydrated.lock().unwrap();
    if !hydrated.lacks(pgno) {
        return Ok(Brought::InFile);
    }
    // Absent in the cut, inside its commit. The map is broken — a plan
    // starts with a snapshot, and a snapshot carries every page — and
    // zeros would go out as data (a 2 GB opener two thirds holes,
    // fleet 2026-09-02): fail the read instead.
    let first = run
        .first()
        .and_then(|(_, page)| page.get(at..at + out.len()));
    let Some(first) = first else {
        return Err(ffi::SQLITE_IOERR_READ);
    };
    if room {
        match land(file, &mut hydrated, &run) {
            ffi::SQLITE_OK => return Ok(Brought::InFile),
            // The disk filled up meanwhile. The read does not need it.
            ffi::SQLITE_FULL => {}
            rc => return Err(rc),
        }
        if !hydrated.lacks(pgno) {
            return Ok(Brought::InFile);
        }
    }
    out.copy_from_slice(first);
    drop(hydrated);
    state.beside.keep(run);
    Ok(Brought::InMemory)
}

/// Writes pages of the cut into the local file, except a page that already holds
/// newer bytes (a checkpoint, or an earlier run) — the cut is older — and one that
/// the database has cut off since.
unsafe fn land(
    file: *mut ffi::sqlite3_file,
    hydrated: &mut Hydrated,
    pages: &[(u32, Vec<u8>)],
) -> c_int {
    let paged = file as *mut PagedFile;
    let write = (*base_methods(file)).xWrite.unwrap();
    for (pgno, page) in pages {
        let pgno = *pgno;
        if !hydrated.lacks(pgno) {
            continue;
        }
        let at = (i64::from(pgno) - 1) * page.len() as i64;
        let rc = write((*paged).base, page.as_ptr().cast(), page.len() as c_int, at);
        if rc != ffi::SQLITE_OK {
            return rc;
        }
        hydrated.insert(pgno);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    // A write (e.g. a checkpoint) establishes the newest bytes for its pages, so
    // mark them hydrated to keep a later read from faulting an older cut page
    // over them.
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if state.reader.is_some() {
        let ps = state.page_size.max(1) as i64;
        let first = (ofst / ps) as u32 + 1;
        let last = ((ofst + amt as i64 - 1) / ps) as u32 + 1;
        let mut hydrated = state.hydrated.lock().unwrap();
        let write = (*base_methods(file)).xWrite.unwrap();
        let rc = write((*paged).base, buf, amt, ofst);
        // Only bytes that landed count: a mark on a failed write would turn
        // the page into a hole the fault path never fills.
        if rc == ffi::SQLITE_OK {
            (first..=last).for_each(|pgno| hydrated.insert(pgno));
        }
        return rc;
    }
    let write = (*base_methods(file)).xWrite.unwrap();
    write((*paged).base, buf, amt, ofst)
}

unsafe extern "C" fn x_close(file: *mut ffi::sqlite3_file) -> c_int {
    let paged = file as *mut PagedFile;
    let rc = match (*base_methods(file)).xClose {
        Some(close) => close((*paged).base),
        None => ffi::SQLITE_OK,
    };
    ffi::sqlite3_free((*paged).base as *mut c_void);
    let state = Box::from_raw((*paged).state);
    let vfs = state.vfs;
    drop(state);
    release(vfs);
    rc
}

/// One user less. The last one frees the allocations of the registration.
unsafe fn release(vfs: *mut ffi::sqlite3_vfs) {
    let app = (*vfs).pAppData as *mut VfsAppData;
    if (*app).users.fetch_sub(1, Ordering::AcqRel) > 1 {
        return;
    }
    drop(Box::from_raw((*vfs).pAppData as *mut VfsAppData));
    drop(CString::from_raw((*vfs).zName as *mut c_char));
    drop(Box::from_raw(vfs));
}

/// Forward an io-method to the base file verbatim.
macro_rules! forward_io {
    ($name:ident ( $($arg:ident : $ty:ty),* ) $(-> $ret:ty)? => $field:ident) => {
        unsafe extern "C" fn $name(file: *mut ffi::sqlite3_file $(, $arg: $ty)*) $(-> $ret)? {
            let paged = file as *mut PagedFile;
            let m = (*base_methods(file)).$field.unwrap();
            m((*paged).base $(, $arg)*)
        }
    };
}

unsafe extern "C" fn x_truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    // The cut ends here from now on. The lock is held over both, as a write
    // of a fault holds it: that one lands before the file is cut, or finds that
    // the cut has ended.
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    let truncate = (*base_methods(file)).xTruncate.unwrap();
    if state.reader.is_none() {
        return truncate((*paged).base, size);
    }
    let ps = state.page_size.max(1) as i64;
    let mut hydrated = state.hydrated.lock().unwrap();
    let rc = truncate((*paged).base, size);
    if rc == ffi::SQLITE_OK {
        hydrated.truncate(((size + ps - 1) / ps).max(0) as u32);
    }
    rc
}
forward_io!(x_sync(flags: c_int) -> c_int => xSync);
forward_io!(x_file_size(size: *mut ffi::sqlite3_int64) -> c_int => xFileSize);
forward_io!(x_lock(lock: c_int) -> c_int => xLock);
forward_io!(x_unlock(lock: c_int) -> c_int => xUnlock);
forward_io!(x_check_reserved_lock(out: *mut c_int) -> c_int => xCheckReservedLock);
forward_io!(x_file_control(op: c_int, arg: *mut c_void) -> c_int => xFileControl);
forward_io!(x_sector_size() -> c_int => xSectorSize);
forward_io!(x_device_characteristics() -> c_int => xDeviceCharacteristics);
forward_io!(x_shm_map(pg: c_int, sz: c_int, ext: c_int, out: *mut *mut c_void) -> c_int => xShmMap);
forward_io!(x_shm_lock(ofst: c_int, n: c_int, flags: c_int) -> c_int => xShmLock);
forward_io!(x_shm_unmap(delete: c_int) -> c_int => xShmUnmap);

unsafe extern "C" fn x_shm_barrier(file: *mut ffi::sqlite3_file) {
    if let Some(barrier) = (*base_methods(file)).xShmBarrier {
        let paged = file as *mut PagedFile;
        barrier((*paged).base);
    }
}

static PAGED_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: Some(x_shm_map),
    xShmLock: Some(x_shm_lock),
    xShmBarrier: Some(x_shm_barrier),
    xShmUnmap: Some(x_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};

// ── vfs methods ───────────────────────────────────────────────────────────────

/// The path SQLite hands `xOpen` is the base VFS's full pathname (absolute,
/// symlinks resolved on unix), so the registered path is spelled the same
/// way, by the same VFS, before the comparison.
unsafe fn full_pathname(base: *mut ffi::sqlite3_vfs, path: &Path) -> Option<CString> {
    let raw = CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
    let mut out = vec![0u8; (*base).mxPathname as usize + 1];
    let full = (*base).xFullPathname?;
    let rc = full(
        base,
        raw.as_ptr(),
        out.len() as c_int,
        out.as_mut_ptr().cast(),
    );
    // SQLITE_OK_SYMLINK (OK in the low byte) reports a resolved symlink.
    if rc & 0xff != ffi::SQLITE_OK {
        return None;
    }
    CStr::from_bytes_until_nul(&out).ok().map(CStr::to_owned)
}

unsafe extern "C" fn x_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let app = &*((*vfs).pAppData as *mut VfsAppData);
    let base = app.base;
    // A separate base file, sized as the base VFS expects.
    let base_file = ffi::sqlite3_malloc((*base).szOsFile) as *mut ffi::sqlite3_file;
    if base_file.is_null() {
        return ffi::SQLITE_NOMEM;
    }
    std::ptr::write_bytes(base_file as *mut u8, 0, (*base).szOsFile as usize);

    let open = (*base).xOpen.unwrap();
    let rc = open(base, name, base_file, flags, out_flags);
    if rc != ffi::SQLITE_OK {
        ffi::sqlite3_free(base_file as *mut c_void);
        return rc;
    }

    // The registration serves one file: the cell's database. Any other
    // main database opened by this VFS name (a backup destination, an
    // inspection copy, a neighbour's file) is a plain file, because a second
    // sparse view of the cut would share the hydration set and mark pages
    // the cell's file never received, so the cell reads holes
    // (CelldPagedVfs.tla, `BreakSecondFileShares`).
    let is_cell = flags & ffi::SQLITE_OPEN_MAIN_DB != 0
        && !name.is_null()
        && CStr::from_ptr(name) == app.path.as_c_str();
    let (reader, page_size) = if is_cell {
        (Some(app.reader.clone()), app.reader.page_size())
    } else {
        (None, 0)
    };
    let state = Box::into_raw(Box::new(FileState {
        vfs,
        reader,
        hydrated: app.hydrated.clone(),
        beside: app.beside.clone(),
        page_size,
    }));
    app.users.fetch_add(1, Ordering::AcqRel);

    let paged = file as *mut PagedFile;
    (*paged).methods = &PAGED_IO_METHODS;
    (*paged).base = base_file;
    (*paged).state = state;

    // Size an EMPTY local main-db file to the cut so its logical size is
    // right and un-faulted pages read as holes we intercept. A later open
    // (the actor's connection, an alarm read) finds a file a checkpoint may
    // have grown past the cut; sizing it again would cut those pages off
    // while their hydration marks survive (CelldPagedVfs.tla,
    // `BreakOpenTruncates`).
    if is_cell {
        let methods = &*base_methods(file);
        let mut size: ffi::sqlite3_int64 = 0;
        let rc = (methods.xFileSize.unwrap())(base_file, &mut size);
        if rc != ffi::SQLITE_OK {
            return rc;
        }
        if size == 0 {
            let end = app.hydrated.lock().unwrap().end;
            let bytes = i64::from(app.reader.page_size()) * i64::from(end);
            let rc = (methods.xTruncate.unwrap())(base_file, bytes);
            if rc != ffi::SQLITE_OK {
                return rc;
            }
        }
    }
    ffi::SQLITE_OK
}

macro_rules! forward_vfs {
    ($name:ident ( $($arg:ident : $ty:ty),* ) $(-> $ret:ty)? => $field:ident) => {
        unsafe extern "C" fn $name(vfs: *mut ffi::sqlite3_vfs $(, $arg: $ty)*) $(-> $ret)? {
            let base = base_vfs(vfs);
            let m = (*base).$field.unwrap();
            m(base $(, $arg)*)
        }
    };
}

forward_vfs!(x_delete(name: *const c_char, sync: c_int) -> c_int => xDelete);
forward_vfs!(x_access(name: *const c_char, flags: c_int, out: *mut c_int) -> c_int => xAccess);
forward_vfs!(x_full_pathname(name: *const c_char, n: c_int, out: *mut c_char) -> c_int => xFullPathname);
forward_vfs!(x_randomness(n: c_int, out: *mut c_char) -> c_int => xRandomness);
forward_vfs!(x_sleep(micros: c_int) -> c_int => xSleep);
forward_vfs!(x_current_time(out: *mut f64) -> c_int => xCurrentTime);
forward_vfs!(x_get_last_error(n: c_int, out: *mut c_char) -> c_int => xGetLastError);

/// A use of a registration, which keeps it alive.
struct Registration(*mut ffi::sqlite3_vfs);

// SAFETY: the count keeps the allocations alive, and what a registration shares
// is immutable, atomic or behind a mutex. SQLite locks its own list of them.
unsafe impl Send for Registration {}

/// The registrations by name. Whoever finds one here takes his use of it under
/// the lock, so it cannot be freed between the two. SQLite's own lookup hands out
/// a pointer that an unregister can free at once.
static REGISTRATIONS: Mutex<BTreeMap<String, Registration>> = Mutex::new(BTreeMap::new());

impl Registration {
    fn find(name: &str) -> Option<Self> {
        let registrations = REGISTRATIONS.lock().unwrap();
        let found = registrations.get(name)?;
        found.app().users.fetch_add(1, Ordering::AcqRel);
        Some(Self(found.0))
    }

    fn app(&self) -> &VfsAppData {
        // SAFETY: this use keeps it alive.
        unsafe { &*((*self.0).pAppData as *mut VfsAppData) }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        // SAFETY: this use ends here, and nothing reads it afterwards.
        unsafe { release(self.0) }
    }
}

/// Opens a database through the VFS `name`, which can be a paged one or any
/// other. SQLite looks the VFS up before it opens a file, and a cell that is
/// evicted in between must not take it away.
pub fn connect(
    path: impl AsRef<Path>,
    flags: rusqlite::OpenFlags,
    name: &str,
) -> rusqlite::Result<rusqlite::Connection> {
    let _registration = Registration::find(name);
    rusqlite::Connection::open_with_flags_and_vfs(path, flags, name)
}

/// A process-unique suffix for each registration, so re-activations never
/// collide on a name: SQLite finds a VFS by name, process-wide, and an
/// unregistered name may still have files open through it.
static REGISTRATION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// The next registration's name, unique in this process.
pub fn next_registration_name() -> String {
    format!(
        "celld-paged-{}",
        REGISTRATION_SEQ.fetch_add(1, Ordering::SeqCst)
    )
}

/// A cut, and which of its pages a file has. It outlives the registration that it comes
/// from, so another one can go on with the file ([`unregister_paged_vfs`]).
#[derive(Clone)]
pub struct Cut {
    reader: Arc<dyn PageReader>,
    hydrated: Arc<Mutex<Hydrated>>,
    beside: OfCut,
}

impl std::fmt::Debug for Cut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cut({:?})", self.hydration())
    }
}

impl Cut {
    /// A cut of which the file has nothing yet. Its pages go to the file as long as the
    /// disk takes them.
    pub fn new(reader: Arc<dyn PageReader>) -> Self {
        Self::beside(reader, Arc::new(Beside::new(0, |_| true)))
    }

    /// A cut whose pages stay in `beside` when the disk has no room to spare.
    pub fn beside(reader: Arc<dyn PageReader>, beside: Arc<Beside>) -> Self {
        let hydrated = Hydrated::new(reader.commit(), reader.page_size());
        Self {
            reader,
            hydrated: Arc::new(Mutex::new(hydrated)),
            beside: OfCut::new(beside),
        }
    }

    pub fn hydration(&self) -> Hydration {
        let hydrated = self.hydrated.lock().unwrap();
        Hydration {
            hydrated: hydrated.count,
            total: hydrated.total(),
            faults: self.reader.faults(),
        }
    }

    /// The memory that it holds: the place of each page in the objects, above all.
    pub fn memory_bytes(&self) -> u64 {
        let held = self.hydrated.lock().unwrap().held.len() as u64 * 8;
        held + self.reader.memory_bytes()
    }
}

/// Registers a paged VFS named `name` that faults the main db's pages in from
/// `cut`. celld opens the cell's database through this VFS name. Call
/// [`unregister_paged_vfs`] when the cell closes.
///
/// `base` names the VFS the paged one wraps; `None` is SQLite's default.
/// celld passes its own named VFS when it runs one, so the local file's I/O
/// stays under that host's control — the deterministic simulation in
/// particular, which cannot judge a crash image written past it.
pub fn register_paged_vfs(
    name: &str,
    base: Option<&str>,
    path: &Path,
    cut: Cut,
) -> crate::error::Result<()> {
    let cname = CString::new(name).map_err(|_| crate::error::Error::LTXCorrupted)?;
    let base_name = base
        .map(CString::new)
        .transpose()
        .map_err(|_| crate::error::Error::LTXCorrupted)?;
    unsafe {
        let base =
            ffi::sqlite3_vfs_find(base_name.as_ref().map_or(std::ptr::null(), |n| n.as_ptr()));
        if base.is_null() {
            return Err(crate::error::Error::Other("no base sqlite VFS".into()));
        }
        let Some(path) = full_pathname(base, path) else {
            return Err(crate::error::Error::Other("paged vfs path".into()));
        };
        let app = Box::into_raw(Box::new(VfsAppData {
            base,
            path,
            reader: cut.reader,
            hydrated: cut.hydrated,
            beside: cut.beside,
            users: std::sync::atomic::AtomicUsize::new(1),
        }));
        let vfs = Box::into_raw(Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: std::mem::size_of::<PagedFile>() as c_int,
            mxPathname: (*base).mxPathname,
            pNext: std::ptr::null_mut(),
            zName: cname.into_raw(),
            pAppData: app as *mut c_void,
            xOpen: Some(x_open),
            xDelete: Some(x_delete),
            xAccess: Some(x_access),
            xFullPathname: Some(x_full_pathname),
            xDlOpen: (*base).xDlOpen,
            xDlError: (*base).xDlError,
            xDlSym: (*base).xDlSym,
            xDlClose: (*base).xDlClose,
            xRandomness: Some(x_randomness),
            xSleep: Some(x_sleep),
            xCurrentTime: Some(x_current_time),
            xGetLastError: Some(x_get_last_error),
            xCurrentTimeInt64: None,
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        let registration = Registration(vfs);
        let rc = ffi::sqlite3_vfs_register(vfs, 0);
        if rc != ffi::SQLITE_OK {
            return Err(crate::error::Error::Other(
                format!("register vfs {name}: {rc}").into(),
            ));
        }
        let mut registrations = REGISTRATIONS.lock().unwrap();
        registrations.insert(name.to_string(), registration);
    }
    Ok(())
}

/// How much of the cut the cell's file holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hydration {
    /// Pages of the cut the file holds (the lock page never counts).
    pub hydrated: u32,
    /// Pages the cut still has, less the lock page.
    pub total: u32,
    /// Faults the registration served so far, foreground and background.
    pub faults: u64,
}

impl Hydration {
    pub fn complete(&self) -> bool {
        self.hydrated >= self.total
    }
}

/// The registration's hydration count, or `None` for an unknown name.
pub fn hydration(name: &str) -> Option<Hydration> {
    Some(Registration::find(name)?.app().hydration())
}

impl VfsAppData {
    fn cut(&self) -> Cut {
        Cut {
            reader: self.reader.clone(),
            hydrated: self.hydrated.clone(),
            beside: self.beside.clone(),
        }
    }

    fn hydration(&self) -> Hydration {
        self.cut().hydration()
    }
}

/// Brings the rest of the cut into the file, object by object, on a connection of its
/// own. A fault follows the tree that a request walks, one page or a run at a time;
/// here nobody waits for a page, so a read takes what lies together in an object,
/// and several run at once. The pages land in the file as those of a fault do. The
/// caller paces the steps and stops them.
pub struct Hydrator {
    conn: rusqlite::Connection,
    /// The cell can be evicted while a step waits for the bucket.
    registration: Registration,
    /// The pages in the order of the objects, from the first step on.
    order: Option<Vec<u32>>,
    cursor: usize,
    landed: u64,
}

/// Reads of the fill that run at once. With the size of a part this bounds what it
/// holds in memory.
const FILL_PARTS: usize = 4;

/// So many pages that the file lacks are looked at for the next part.
const FILL_WINDOW: usize = 1024;

impl Hydrator {
    pub fn open(name: &str, path: &Path) -> crate::error::Result<Self> {
        let registration = Registration::find(name)
            .ok_or_else(|| crate::error::Error::Other("hydrator: vfs is gone".into()))?;
        let conn = rusqlite::Connection::open_with_flags_and_vfs(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            name,
        )
        .map_err(|error| crate::error::Error::Other(format!("hydrator open: {error}").into()))?;
        Ok(Self {
            conn,
            registration,
            order: None,
            cursor: 0,
            landed: 0,
        })
    }

    /// The bytes that this fill has brought into the file so far.
    pub fn landed(&self) -> u64 {
        self.landed
    }

    /// The bytes that [`Self::step`] with so many `pages` brings into the file at most.
    pub fn step_bytes(&self, pages: u32) -> u64 {
        let app = self.registration.app();
        let page = u64::from(app.reader.page_size());
        let progress = app.hydration();
        let missing = u64::from(progress.total.saturating_sub(progress.hydrated)) * page;
        // The last round of a step begins when a page is still to come.
        let round = FILL_PARTS as u64 * FILL_PART_DECODED_BYTES.max(page);
        missing.min(u64::from(pages) * page + round)
    }

    /// Brings at least `pages` pages that the file lacks, or all that are left;
    /// returns the count afterwards. After an error the next step goes on with what
    /// is still missing.
    pub fn step(&mut self, pages: u32) -> crate::error::Result<Hydration> {
        let app = self.registration.app();
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        // SAFETY: `conn` is open, and FILE_POINTER hands out its main file.
        let rc = unsafe {
            ffi::sqlite3_file_control(
                self.conn.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&mut file as *mut *mut ffi::sqlite3_file).cast(),
            )
        };
        if rc != ffi::SQLITE_OK || file.is_null() {
            return Err(crate::error::Error::Other("hydrator: no main file".into()));
        }
        let order = self.order.get_or_insert_with(|| app.reader.by_object());
        let start = app.hydration().hydrated;
        loop {
            let mut parts: Vec<Vec<u32>> = Vec::with_capacity(FILL_PARTS);
            let mut next = self.cursor;
            while parts.len() < FILL_PARTS {
                let (mut lacking, mut places) = (Vec::new(), Vec::new());
                {
                    let hydrated = app.hydrated.lock().unwrap();
                    while next < order.len() && lacking.len() < FILL_WINDOW {
                        if hydrated.lacks(order[next]) {
                            lacking.push(order[next]);
                            places.push(next);
                        }
                        next += 1;
                    }
                }
                let taken = app.reader.part(&lacking);
                if taken == 0 {
                    break;
                }
                lacking.truncate(taken);
                next = places[taken - 1] + 1;
                parts.push(lacking);
            }
            if parts.is_empty() {
                let progress = app.hydration();
                if progress.complete() {
                    return Ok(progress);
                }
                // The walk leaves nothing behind that the file lacks.
                let missing = progress.total - progress.hydrated;
                return Err(crate::error::Error::Other(
                    format!("hydrate: no object has {missing} pages of the cut").into(),
                ));
            }
            let reader = &*app.reader;
            let reads: Vec<_> = std::thread::scope(|scope| {
                let others: Vec<_> = parts[1..]
                    .iter()
                    .map(|part| scope.spawn(move || reader.read_part(part)))
                    .collect();
                let first = reader.read_part(&parts[0]);
                let others = others.into_iter().map(|other| {
                    let panicked = || crate::error::Error::Other("hydrate: a read panicked".into());
                    other.join().unwrap_or_else(|_| Err(panicked()))
                });
                std::iter::once(first).chain(others).collect()
            });
            let mut failed = None;
            for read in reads {
                let landed = read.and_then(|part| {
                    let mut hydrated = app.hydrated.lock().unwrap();
                    let had = hydrated.count;
                    // SAFETY: `file` is the live main file of this connection.
                    let rc = unsafe { land(file, &mut hydrated, &part) };
                    self.landed +=
                        u64::from(hydrated.count - had) * u64::from(app.reader.page_size());
                    match rc {
                        ffi::SQLITE_OK => Ok(()),
                        rc => Err(crate::error::Error::Other(
                            format!("hydrate: sqlite rc {rc}").into(),
                        )),
                    }
                });
                failed = failed.or(landed.err());
            }
            if let Some(error) = failed {
                // What a part of this step brought stays; the rest is looked for
                // again from the same place.
                return Err(error);
            }
            // The segment of each request's write is synced, and on ext4 that can wait
            // for whatever this file has unwritten. So the fill waits for its pages
            // itself, without the lock, and leaves little behind for a request.
            // SAFETY: `file` is the live main file of this connection.
            let rc = unsafe {
                let sync = (*base_methods(file)).xSync.unwrap();
                sync((*(file as *mut PagedFile)).base, ffi::SQLITE_SYNC_NORMAL)
            };
            if rc != ffi::SQLITE_OK {
                return Err(crate::error::Error::Other(
                    format!("hydrate: sync: sqlite rc {rc}").into(),
                ));
            }
            self.cursor = next;
            let progress = app.hydration();
            if progress.complete() || progress.hydrated.saturating_sub(start) >= pages {
                return Ok(progress);
            }
        }
    }
}

/// Unregisters a paged VFS registered by [`register_paged_vfs`]. Its last user
/// frees it.
///
/// Returns the cut with the pages of it that the file has, if no connection is left that
/// could change the file. When it has all of them, the file is the whole database.
/// Otherwise only a registration with this cut can go on with it: the holes read as
/// zeros. The pages of the cut went past SQLite, so the caller has to sync the file
/// before it relies on it after a crash.
pub fn unregister_paged_vfs(name: &str) -> crate::error::Result<Option<Cut>> {
    let mut registrations = REGISTRATIONS.lock().unwrap();
    let registration = registrations.remove(name);
    let mut cut = None;
    if let Some(registration) = registration {
        // A new user comes only through the name, under this lock.
        let app = registration.app();
        cut = (app.users.load(Ordering::Acquire) == 1).then(|| app.cut());
        app.beside.forget();
        // SAFETY: SQLite forgets the pointer before this use of it ends.
        unsafe { ffi::sqlite3_vfs_unregister(registration.0) };
    }
    Ok(cut)
}
