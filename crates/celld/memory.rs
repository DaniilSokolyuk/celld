// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What the process holds, and how much of that a cell actually holds.
//!
//! Process RSS and cgroup memory answer different questions. RSS describes the
//! process, while `memory.current` is the complete charge that the kernel
//! constrains. `memory.stat` identifies inactive file pages that the kernel can
//! reclaim, so the ordinary pressure measurement does not treat that cache as
//! a cell working set. [`sample`] obtains the measurements in one sampling
//! turn and keeps their relationship intact.

/// A memory sample from one sampling turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sample {
    pub rss_bytes: u64,
    pub in_use_bytes: u64,
    pub cgroup_working_set_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
    pub cgroup_unreclaimable_bytes: Option<u64>,
}

/// The resident set size and the memory a cell holds, together.
pub fn sample() -> Sample {
    let rss_bytes = resident_bytes();
    let cgroup = cgroup_memory();
    Sample {
        rss_bytes,
        in_use_bytes: rss_bytes.saturating_sub(allocator_slack_bytes()),
        cgroup_working_set_bytes: cgroup.map(|memory| memory.working_set_bytes),
        cgroup_current_bytes: cgroup.map(|memory| memory.current_bytes),
        cgroup_unreclaimable_bytes: cgroup.map(|memory| memory.unreclaimable_bytes),
    }
}

/// The time of the CPU that this thread has had, in microseconds.
pub(crate) fn thread_cpu_us() -> u64 {
    // SAFETY: the call fills the value, and this clock exists on Linux and macOS.
    let time = unsafe {
        let mut time = std::mem::zeroed::<libc::timespec>();
        libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time);
        time
    };
    time.tv_sec as u64 * 1_000_000 + time.tv_nsec as u64 / 1_000
}

/// Only what the kernel charges, without the statistics of the allocator: cheap
/// enough to take several times a second. `None` outside a cgroup.
pub(crate) fn sample_cgroup() -> Option<Sample> {
    cgroup_memory().map(|memory| Sample {
        cgroup_working_set_bytes: Some(memory.working_set_bytes),
        cgroup_current_bytes: Some(memory.current_bytes),
        cgroup_unreclaimable_bytes: Some(memory.unreclaimable_bytes),
        ..Sample::default()
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CgroupMemory {
    current_bytes: u64,
    working_set_bytes: u64,
    unreclaimable_bytes: u64,
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // cgroup files are kernel telemetry.
fn cgroup_memory() -> Option<CgroupMemory> {
    for (current_path, stat_path, inactive_key) in [
        (
            "/sys/fs/cgroup/memory.current",
            "/sys/fs/cgroup/memory.stat",
            "inactive_file",
        ),
        (
            "/sys/fs/cgroup/memory/memory.usage_in_bytes",
            "/sys/fs/cgroup/memory/memory.stat",
            "total_inactive_file",
        ),
    ] {
        let Ok(current) = std::fs::read_to_string(current_path) else {
            continue;
        };
        let Some(current_bytes) = current.trim().parse::<u64>().ok() else {
            continue;
        };
        let stat = std::fs::read_to_string(stat_path).unwrap_or_default();
        return Some(cgroup_memory_from_stat(current_bytes, &stat, inactive_key));
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn cgroup_memory() -> Option<CgroupMemory> {
    None
}

#[cfg(any(target_os = "linux", test))]
fn memory_stat_value(stat: &str, key: &str) -> Option<u64> {
    stat.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        (fields.next()? == key)
            .then(|| fields.next()?.parse::<u64>().ok())
            .flatten()
    })
}

#[cfg(any(target_os = "linux", test))]
fn cgroup_memory_from_stat(current_bytes: u64, stat: &str, inactive_key: &str) -> CgroupMemory {
    let inactive_file_bytes = memory_stat_value(stat, inactive_key)
        .or_else(|| {
            (inactive_key == "total_inactive_file")
                .then(|| memory_stat_value(stat, "inactive_file"))
                .flatten()
        })
        .unwrap_or_default();
    // The files are separate kernel snapshots. If the inactive charge
    // races above the earlier current charge, using zero would hide all
    // active memory from the ordinary pressure and rollout gates.
    let working_set_bytes = current_bytes
        .checked_sub(inactive_file_bytes)
        .unwrap_or(current_bytes);
    // A database that is read twice is active file cache, and the kernel takes
    // that back too: at the limit it moves active pages to the inactive list
    // and drops them. Only a page that still has to reach the disk is not
    // free yet. Memory of a tmpfs is on neither list, so it stays charged.
    // Reclaimable slab is the cache of names and inodes of those files.
    let [active, slab, dirty, writeback] = if inactive_key == "total_inactive_file" {
        ["total_active_file", "", "total_dirty", "total_writeback"]
    } else {
        [
            "active_file",
            "slab_reclaimable",
            "file_dirty",
            "file_writeback",
        ]
    }
    .map(|key| memory_stat_value(stat, key).unwrap_or_default());
    CgroupMemory {
        current_bytes,
        working_set_bytes,
        // A page that was just written is on the inactive list, so the dirty
        // ones come off the whole cache and not off the active part.
        unreclaimable_bytes: current_bytes
            .checked_sub(
                (inactive_file_bytes.saturating_add(active))
                    .saturating_sub(dirty.saturating_add(writeback))
                    .saturating_add(slab),
            )
            .unwrap_or(working_set_bytes),
    }
}

/// The active memory-cgroup limit. `None` means that no finite cgroup limit is
/// readable, so the caller must use the host memory size.
#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // cgroup files are kernel telemetry.
pub(crate) fn cgroup_limit_bytes() -> Option<u64> {
    for path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(raw) = std::fs::read_to_string(path) {
            if let Ok(limit) = raw.trim().parse::<u64>() {
                // cgroup v1 reports "no limit" as a huge page-rounded value.
                if limit < (1 << 50) {
                    return Some(limit);
                }
            }
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn cgroup_limit_bytes() -> Option<u64> {
    None
}

/// What the node may use: the limit of its container or `CELLD_MAX_RSS_MB`, the smaller
/// one. `None` without either.
pub(crate) fn limit_bytes() -> Option<u64> {
    let configured = crate::env_vars::optional::<u64>("CELLD_MAX_RSS_MB")
        .expect("validated CELLD_MAX_RSS_MB")
        .filter(|megabytes| *megabytes > 0)
        .map(|megabytes| megabytes.saturating_mul(1 << 20));
    cgroup_limit_bytes().into_iter().chain(configured).min()
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // `/proc` is host telemetry, not node storage.
pub fn resident_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|statm| statm.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map(|pages| pages.saturating_mul(page_size()))
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
fn page_size() -> u64 {
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(size).ok().filter(|s| *s > 0).unwrap_or(4_096)
}

#[cfg(target_os = "macos")]
pub fn resident_bytes() -> u64 {
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    let got = unsafe {
        libc::proc_pidinfo(
            // This samples the actual process RSS, so it needs the real host pid.
            libc::getpid(),
            libc::PROC_PIDTASKINFO,
            0,
            (&raw mut info).cast(),
            size,
        )
    };
    if got == size {
        info.pti_resident_size
    } else {
        0
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn resident_bytes() -> u64 {
    0
}

/// The pages jemalloc holds but nothing uses: `stats.resident` less
/// `stats.allocated`. The statistics are cached, so the epoch must advance
/// first. A failure gives zero, which makes the sample equal to RSS.
pub fn allocator_slack_bytes() -> u64 {
    if tikv_jemalloc_ctl::epoch::advance().is_err() {
        return 0;
    }
    let Ok(resident) = tikv_jemalloc_ctl::stats::resident::read() else {
        return 0;
    };
    let Ok(allocated) = tikv_jemalloc_ctl::stats::allocated::read() else {
        return 0;
    };
    (resident as u64).saturating_sub(allocated as u64)
}

/// The allocator's own view of the heap, for `/state`.
///
/// RSS and `in_use_bytes` cannot say whether memory belongs to Rust or to
/// V8: V8 maps its heaps itself, so both counts include it. `allocated` is
/// what Rust code holds right now, `active` adds the pages jemalloc has
/// given to size classes, `resident` adds the dirty pages it keeps for
/// reuse, and `mapped` and `retained` are its address space. The residual
/// a hibernated cell leaves (about 160 KB on GCE, measured 2026-09-03)
/// is in `allocated` if it is a Rust structure and outside it if it is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AllocatorStats {
    pub allocated_bytes: u64,
    pub active_bytes: u64,
    pub resident_bytes: u64,
    pub mapped_bytes: u64,
    pub retained_bytes: u64,
}

/// The allocator statistics after one epoch advance, or `None` when jemalloc
/// cannot answer, so a broken allocator does not break `/state`.
pub fn allocator_stats() -> Option<AllocatorStats> {
    tikv_jemalloc_ctl::epoch::advance().ok()?;
    Some(AllocatorStats {
        allocated_bytes: tikv_jemalloc_ctl::stats::allocated::read().ok()? as u64,
        active_bytes: tikv_jemalloc_ctl::stats::active::read().ok()? as u64,
        resident_bytes: tikv_jemalloc_ctl::stats::resident::read().ok()? as u64,
        mapped_bytes: tikv_jemalloc_ctl::stats::mapped::read().ok()? as u64,
        retained_bytes: tikv_jemalloc_ctl::stats::retained::read().ok()? as u64,
    })
}

/// Keeps the page caches of SQLite below their common limit.
pub struct PageCaches(celld_logic::page_cache::PageCache);

impl PageCaches {
    pub fn new(limit: celld_logic::page_cache::PageCache) -> Self {
        Self(limit)
    }

    /// Compare the caches with their limit, once for each full sample, and bring
    /// them down to it. True if memory went back: the sample is then old, and the
    /// node must not shed cells for it.
    pub async fn keep(
        &mut self,
        used_bytes: u64,
        runtime: &crate::runtime::RuntimeManager,
    ) -> bool {
        let cached = crate::storage::page_cache_bytes();
        let target = (self.0).target(crate::asyncrt::mono_ms(), used_bytes, cached);
        if cached <= target {
            return false;
        }
        if !runtime.release_page_caches(cached - target).await {
            return false;
        }
        let _ = crate::asyncrt::blocking(give_back_free_pages).await;
        let released = cached.saturating_sub(crate::storage::page_cache_bytes());
        tracing::debug!(
            event = "page_caches_released",
            cached,
            target,
            released,
            "the page caches of the databases that were idle the longest went back"
        );
        released > 0
    }
}

/// The variable in which an operator sets options of jemalloc.
const MALLOC_CONF_VAR: &str = match cfg!(target_os = "linux") {
    true => "MALLOC_CONF",
    false => "_RJEM_MALLOC_CONF",
};

/// The container size, in bytes, up to which freed pages go back after a second.
const SHORT_DECAY_LIMIT_BYTES: u64 = 1 << 30;

/// Does a node in a container of `limit` bytes give its freed pages back sooner?
/// jemalloc keeps them for 10 seconds, and under steady writes that was 44 MB that
/// nobody used in a container of 256 MiB. A larger node has the room and keeps the
/// default. So does one whose operator set a decay in `MALLOC_CONF`.
fn short_decay(limit: Option<u64>, configured: &str) -> bool {
    limit.is_some_and(|limit| limit <= SHORT_DECAY_LIMIT_BYTES) && !configured.contains("decay_ms")
}

/// Give freed pages back after one second, and to the kernel at once instead of
/// through the "muzzy" state, in which they still count as resident.
fn set_decay() {
    let decays = [("dirty_decay_ms", 1_000_isize), ("muzzy_decay_ms", 0)];
    for (name, ms) in decays {
        // The arenas to come, and then the ones that the start has used. The others
        // answer with an error and take the default when they are created.
        let set = |key: String| {
            let key = format!("{key}\0");
            // SAFETY: the key ends in a NUL, and both controls take an `ssize_t`.
            unsafe { tikv_jemalloc_ctl::raw::write(key.as_bytes(), ms) }
        };
        if let Err(error) = set(format!("arenas.{name}")) {
            tracing::warn!(%error, name, "the allocator keeps its default decay");
        }
        for arena in 0..tikv_jemalloc_ctl::arenas::narenas::read().unwrap_or(0) {
            let key = format!("arena.{arena}.{name}");
            // The arena of the large blocks keeps nothing already.
            // SAFETY: the key ends in a NUL, and both controls are an `ssize_t`.
            let now =
                unsafe { tikv_jemalloc_ctl::raw::read::<isize>(format!("{key}\0").as_bytes()) };
            if now.is_ok_and(|now| now != 0) {
                let _ = set(key);
            }
        }
    }
}

/// Ask jemalloc to give freed pages back on a timer. Its 10-second decay runs
/// only when a thread next calls the allocator, which a node that just shed its
/// working set does not do. This repairs what RSS reports, not the decision.
///
/// macOS has no background thread, so the failure is expected there and is
/// logged rather than raised. It matters to an operator: without the thread,
/// retention is never purged, and the absolute cap in `PressureConfig` is the
/// only thing between the process and a kill by the operating system.
pub fn tune_allocator() {
    let configured = std::env::var(MALLOC_CONF_VAR).unwrap_or_default();
    if short_decay(cgroup_limit_bytes(), &configured) {
        set_decay();
    }
    if let Err(error) = tikv_jemalloc_ctl::background_thread::write(true) {
        tracing::warn!(
            %error,
            "the allocator will not run a background thread, so freed pages \
             return only when a thread allocates again"
        );
    }
}

/// Take a file that is on the disk out of the file cache. Nobody reads the log of
/// a neighbour while that one lives, and an outage of the store leaves hundreds
/// of MB of it. They fill the cgroup up to its limit, and then the node sheds its
/// cells and takes no others, with 27 MB in use.
#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // Advice about the cache of the host, best effort.
pub(crate) fn drop_file_cache(path: &std::path::Path) {
    use std::os::fd::AsRawFd as _;
    if let Ok(file) = std::fs::File::open(path) {
        // SAFETY: the descriptor is open for the whole call. The advice changes
        // no data, and pages that are not written back stay.
        unsafe {
            libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn drop_file_cache(_: &std::path::Path) {}

/// Less than this is not worth a walk through every arena.
const WORTH_A_PURGE: u64 = 4 << 20;

/// Give the free pages of the allocator back before a sample closes the node to new
/// cells or evicts one. It walks every arena, so it runs on a blocking thread, and only
/// when enough would return. Returns what the allocator kept.
///
/// The decay is not enough for it. The thread of jemalloc that runs it can go to sleep
/// while the pages come, and then nobody wakes it before 4 MiB more are free: in 4 of 30
/// runs of a test 98 MB stayed for as long as it looked.
pub fn give_back_free_pages() -> Option<u64> {
    tikv_jemalloc_ctl::epoch::advance().ok()?;
    // Unlike `allocator_slack_bytes`, without metadata and the holes in pages
    // that are in use: no purge returns those. 4096 is `MALLCTL_ARENAS_ALL`.
    let control = |name: &[u8]| {
        // SAFETY: each of these is a `size_t`, and the names end with a zero.
        unsafe { tikv_jemalloc_ctl::raw::read::<usize>(name) }.unwrap_or_default() as u64
    };
    let kept = (control(b"stats.arenas.4096.pdirty\0") + control(b"stats.arenas.4096.pmuzzy\0"))
        .saturating_mul(control(b"arenas.page\0"));
    if kept < WORTH_A_PURGE {
        return None;
    }
    purge_allocator();
    Some(kept)
}

fn purge_allocator() {
    // 4096 is `MALLCTL_ARENAS_ALL`.
    let name = c"arena.4096.purge";
    let null = std::ptr::null_mut::<libc::c_void>;
    // SAFETY: the name is a C string, and this control takes and returns no
    // value. It touches only pages that no allocation uses.
    let error = unsafe {
        tikv_jemalloc_sys::mallctl(name.as_ptr(), null(), std::ptr::null_mut(), null(), 0)
    };
    if error != 0 {
        tracing::debug!(error, "the allocator did not give its free pages back");
    }
}

#[cfg(test)]
mod decay_tests {
    use super::*;

    #[test]
    fn only_a_small_container_without_a_setting_gets_the_short_decay() {
        let mib = |mib: u64| Some(mib << 20);
        assert!(short_decay(mib(256), ""));
        assert!(short_decay(mib(1024), "narenas:2"));
        assert!(!short_decay(mib(1025), ""));
        assert!(!short_decay(None, ""));
        assert!(!short_decay(mib(256), "dirty_decay_ms:5000"));
    }

    #[test]
    fn the_short_decay_reaches_the_arenas_in_use_and_the_ones_to_come() {
        let read = |key: &str| {
            // SAFETY: both controls return an `ssize_t`.
            unsafe { tikv_jemalloc_ctl::raw::read::<isize>(key.as_bytes()) }.unwrap()
        };
        set_decay();
        for arenas in ["arena.0", "arenas"] {
            assert_eq!(read(&format!("{arenas}.dirty_decay_ms\0")), 1_000);
            assert_eq!(read(&format!("{arenas}.muzzy_decay_ms\0")), 0);
        }
    }
}

#[cfg(all(test, celld_internal_tests))]
mod internal_tests {
    include!(env!("CELLD_INTERNAL_MEMORY_TESTS"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout};

    /// A block of one of the allocations that a node makes, with what frees it.
    struct Block {
        at: *mut u8,
        free: Box<dyn FnOnce()>,
    }

    type Source = (&'static str, fn(usize) -> Block);

    fn of_rust(bytes: usize) -> Block {
        let layout = Layout::from_size_align(bytes, 16).unwrap();
        // The unit tests run on the allocator of the system, so this asks jemalloc itself.
        // SAFETY: the layout has a size, and the block is freed once, with the same one.
        let at = unsafe { tikv_jemallocator::Jemalloc.alloc(layout) };
        let free = move || unsafe { tikv_jemallocator::Jemalloc.dealloc(at, layout) };
        Block {
            at,
            free: Box::new(free),
        }
    }

    /// Who allocates in the process. On macOS only Rust uses jemalloc.
    #[cfg(not(target_os = "linux"))]
    const SOURCES: [Source; 1] = [("Rust", of_rust)];
    #[cfg(target_os = "linux")]
    const SOURCES: [Source; 4] = [
        ("Rust", of_rust),
        ("C", |bytes| {
            // SAFETY: the block is freed once.
            let at = unsafe { libc::malloc(bytes) };
            let free = move || unsafe { libc::free(at) };
            Block {
                at: at.cast(),
                free: Box::new(free),
            }
        }),
        ("SQLite", |bytes| {
            // SAFETY: the block is freed once.
            let at = unsafe { rusqlite::ffi::sqlite3_malloc64(bytes as u64) };
            let free = move || unsafe { rusqlite::ffi::sqlite3_free(at) };
            Block {
                at: at.cast(),
                free: Box::new(free),
            }
        }),
        ("an ArrayBuffer", |bytes| {
            crate::runtime::init_engine();
            // One for the thread, because isolates have to end in the reverse order.
            thread_local! {
                static ISOLATE: std::cell::RefCell<v8::OwnedIsolate> =
                    v8::Isolate::new(v8::CreateParams::default()).into();
            }
            let store = ISOLATE
                .with_borrow_mut(|isolate| v8::ArrayBuffer::new_backing_store(isolate, bytes));
            let at = store.data().unwrap().as_ptr().cast();
            Block {
                at,
                free: Box::new(move || drop(store)),
            }
        }),
    ];

    /// One allocator serves the whole process. A second one keeps free pages by rules of
    /// its own, and a node of 256 MiB dies of them.
    #[test]
    fn every_library_gets_its_memory_from_one_allocator() {
        let allocated = || {
            // SAFETY: this control returns a `u64`, and counts for this thread alone.
            unsafe { tikv_jemalloc_ctl::raw::read::<u64>(b"thread.allocated\0") }.unwrap()
        };
        for (who, allocate) in SOURCES {
            for bytes in [100 << 10, 3 << 20] {
                let before = allocated();
                let block = allocate(bytes);
                let more = allocated() - before;
                (block.free)();
                assert!(more >= bytes as u64, "{who}: {more} of {bytes}");
            }
        }
    }

    /// Two tests look at the free pages, which all of the process has together.
    static FREE_PAGES: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// macOS counts a freed page as resident until it needs it.
    #[cfg(target_os = "linux")]
    #[test]
    fn freed_memory_goes_back_to_the_kernel() {
        const ALL: usize = 200 << 20;
        let _alone = FREE_PAGES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        set_decay();
        let _ = tikv_jemalloc_ctl::background_thread::write(true);
        // Not the memory of the process: other tests allocate and free meanwhile.
        let resident = |blocks: &[usize], bytes: usize| -> usize {
            // SAFETY: the call reads no memory. An error says that a page is not mapped.
            unsafe {
                let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
                let of_one = |at: &usize| {
                    let from = at.next_multiple_of(page);
                    let pages = (at + bytes - from) / page;
                    let mut resident = vec![0; pages];
                    libc::mincore(from as *mut _, pages * page, resident.as_mut_ptr());
                    resident.iter().filter(|page| **page & 1 == 1).count() * page
                };
                blocks.iter().map(of_one).sum()
            }
        };
        for (who, allocate) in SOURCES {
            for bytes in [64 << 10, 1 << 20, 5 << 20, 10 << 20, 25 << 20] {
                // An isolate for each small buffer takes too long.
                let all = if who == "an ArrayBuffer" {
                    ALL / 8
                } else {
                    ALL
                };
                let blocks = (0..(all / bytes).max(2)).map(|_| {
                    let block = allocate(bytes);
                    // SAFETY: the block is as large.
                    unsafe { block.at.write_bytes(1, bytes) };
                    block
                });
                let mut blocks: Vec<Block> = blocks.collect();
                // Every other one stays for a while, so that no heap can shrink at its end.
                let mut kept = Vec::new();
                let mut freed = Vec::new();
                for (n, block) in blocks.drain(..).enumerate() {
                    match n % 2 {
                        0 => {
                            freed.push(block.at as usize);
                            (block.free)();
                        }
                        _ => kept.push(block),
                    }
                }
                let most = freed.len() * bytes / 8;
                let mut left = resident(&freed, bytes);
                // jemalloc gives a block of 8 MiB back at once. A smaller one waits for the
                // decay, or for the node to ask.
                if bytes < 8 << 20 {
                    for _ in 0..30 {
                        if left <= most {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(100));
                        left = resident(&freed, bytes);
                    }
                    give_back_free_pages();
                    left = resident(&freed, bytes);
                }
                kept.into_iter().for_each(|block| (block.free)());
                assert!(left <= most, "{who}, {bytes}: {left} bytes stay");
            }
        }
    }

    #[test]
    fn free_pages_go_back_before_a_decision() {
        const BYTES: usize = 64 << 10;
        let _alone = FREE_PAGES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let blocks: Vec<Block> = (0..2_048).map(|_| of_rust(BYTES)).collect();
        for block in blocks {
            // SAFETY: the block is as large.
            unsafe { block.at.write_bytes(1, BYTES) };
            (block.free)();
        }
        give_back_free_pages();
        // Nothing is left that a second call would return.
        let left = give_back_free_pages().unwrap_or(0);
        assert!(left < 16 << 20, "{left}");
    }

    #[test]
    fn file_cache_is_reclaimable_whether_it_is_active_or_not() {
        for (stat, key, working_set, unreclaimable) in [
            // A database read twice, with shared memory beside it.
            (
                "file 850\nshmem 50\nactive_file 600\ninactive_file 200\n",
                "inactive_file",
                800,
                200,
            ),
            // Pages that are not on the disk yet.
            (
                "active_file 600\ninactive_file 200\nfile_dirty 70\nfile_writeback 30\n",
                "inactive_file",
                800,
                300,
            ),
            (
                "inactive_file 500\nfile_dirty 500\n",
                "inactive_file",
                500,
                1000,
            ),
            // cgroup v1 has the sums of the whole hierarchy.
            (
                "active_file 1\ntotal_active_file 600\ntotal_inactive_file 200\ntotal_dirty 40\n",
                "total_inactive_file",
                800,
                240,
            ),
            // The names of many small files.
            (
                "slab_reclaimable 90\ninactive_file 200\n",
                "inactive_file",
                800,
                710,
            ),
            // The two files are read one after the other.
            (
                "active_file 900\ninactive_file 200\n",
                "inactive_file",
                800,
                800,
            ),
            ("", "inactive_file", 1000, 1000),
        ] {
            let memory = cgroup_memory_from_stat(1000, stat, key);
            assert_eq!(memory.current_bytes, 1000);
            assert_eq!(memory.working_set_bytes, working_set, "{stat:?}");
            assert_eq!(memory.unreclaimable_bytes, unreclaimable, "{stat:?}");
        }
    }
}
