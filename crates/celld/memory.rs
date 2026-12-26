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
fn cgroup_limit_bytes() -> Option<u64> {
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

/// The C allocator's own view of its heap, for `/state`, on Linux only.
///
/// Rust allocates through jemalloc, but SQLite and V8's C++ side allocate
/// through the system allocator, and glibc keeps a freed chunk in its
/// arena until the top of that arena is free. `in_use` is what those
/// callers hold and `free` is what glibc keeps for them; RSS counts both.
/// The residual a hibernated cell left on GCE (2026-09-03) survived
/// every isolate being freed, so this is the counter that decides whether
/// it is glibc retention.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LibcMallocStats {
    pub in_use_bytes: u64,
    pub free_bytes: u64,
    pub mmap_bytes: u64,
    pub arena_bytes: u64,
}

#[cfg(target_os = "linux")]
pub fn libc_malloc_stats() -> Option<LibcMallocStats> {
    // `mallinfo2` exists from glibc 2.33, and the release binaries link
    // against 2.31, so the symbol is resolved at run time: a node on an
    // older libc reports null instead of the binary failing to link. The
    // older `mallinfo` is not a fallback, because its fields are `int` and
    // wrap above 2 GiB, which a 16 GB node reaches.
    // SAFETY: `dlsym` on the default namespace takes a C string; the symbol
    // has the documented signature, reads allocator statistics, and takes
    // no pointer.
    let info = unsafe {
        let symbol = libc::dlsym(libc::RTLD_DEFAULT, c"mallinfo2".as_ptr());
        if symbol.is_null() {
            return None;
        }
        let mallinfo2: unsafe extern "C" fn() -> libc::mallinfo2 = std::mem::transmute(symbol);
        mallinfo2()
    };
    Some(LibcMallocStats {
        in_use_bytes: info.uordblks as u64,
        free_bytes: info.fordblks as u64,
        mmap_bytes: info.hblkhd as u64,
        arena_bytes: info.arena as u64,
    })
}

#[cfg(not(target_os = "linux"))]
pub fn libc_malloc_stats() -> Option<LibcMallocStats> {
    None
}

/// Growth of the C allocator's free lists since the last trim that earns
/// another one. A trim walks every free chunk of every arena, so it is not
/// worth running for the churn of ordinary requests; 32 MiB is about a
/// hundred evicted cells' storage caches, so a node hibernating cells
/// trims within seconds of the first batch and a busy node with nothing
/// freed never does.
const C_HEAP_TRIM_THRESHOLD_BYTES: u64 = 32 << 20;

/// The free-list size at the last trim, lowered whenever the lists shrink
/// below it, so a trim answers memory freed since then and not the chunks a
/// previous trim already gave back: `mallinfo2` keeps counting a trimmed
/// chunk as free, because trimming decommits its pages and does not take it
/// off the list.
static C_HEAP_FREE_AT_TRIM: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Give the kernel the pages the C allocator keeps for memory that SQLite
/// and V8's C++ side freed, once enough has been freed since the last time.
///
/// glibc keeps a freed chunk in its arena until the top of that arena is
/// free, and a cell's storage is freed in the middle of an arena when the
/// cell stops. Every eviction therefore left about 300 KB on glibc's free
/// lists: with 5,000 cells hibernated a node held 1.5 GB there and reported
/// 1.6 GB of RSS, and one trim took it to 126 MB (GCE, 2026-09-04).
/// jemalloc's background thread already does this for the Rust heap.
///
/// Returns the free-list size that earned the trim, for the log. The sample
/// that follows sees the node without the retained pages, so the pressure
/// classifier measures cells and not the allocator.
pub fn trim_c_heap_if_retained() -> Option<u64> {
    use std::sync::atomic::Ordering;
    let free_bytes = libc_malloc_stats()?.free_bytes;
    let floor = C_HEAP_FREE_AT_TRIM
        .fetch_min(free_bytes, Ordering::Relaxed)
        .min(free_bytes);
    if free_bytes.saturating_sub(floor) < C_HEAP_TRIM_THRESHOLD_BYTES {
        return None;
    }
    let started_ms = crate::asyncrt::mono_ms();
    trim_c_heap();
    C_HEAP_FREE_AT_TRIM.store(free_bytes, Ordering::Relaxed);
    tracing::debug!(
        event = "c_heap_trimmed",
        free_bytes,
        elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(started_ms),
        "returned the C allocator's retained free pages to the kernel"
    );
    Some(free_bytes)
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
        let _ = crate::asyncrt::blocking(trim_c_heap).await;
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

#[cfg(target_os = "linux")]
fn trim_c_heap() {
    // SAFETY: `malloc_trim` takes a pad size and touches only the
    // allocator's own bookkeeping.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(target_os = "linux"))]
fn trim_c_heap() {}

/// The container size, in bytes, up to which freed pages go back after a second.
const SHORT_DECAY_LIMIT_BYTES: u64 = 1 << 30;

/// Does a node in a container of `limit` bytes give its freed pages back sooner?
/// jemalloc keeps them for 10 seconds, and under steady writes that was 44 MB that
/// nobody used in a container of 256 MiB. A larger node has the room and keeps the
/// default. So does one whose operator set a decay in `_RJEM_MALLOC_CONF`.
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
            let _ = set(format!("arena.{arena}.{name}"));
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
    let configured = std::env::var("_RJEM_MALLOC_CONF").unwrap_or_default();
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

/// Say that buffers of `bytes` together were freed, or are about to be, by code
/// that goes through many large ones: the rows of a node log. When they add up to
/// a window of a recovery, the pages that jemalloc keeps go back to the kernel.
///
/// jemalloc keeps a freed page for about 10 seconds. A recovery that reads 100 MB
/// a second then holds far more in free pages than in rows: 158 MB with 22 MB in
/// use. The kernel cannot reclaim them, and a container of 256 MiB is killed.
pub(crate) fn large_buffers_freed(bytes: usize) {
    static WINDOW: std::sync::LazyLock<u64> =
        std::sync::LazyLock::new(crate::machine::recovery_window_bytes);
    give_back_after(bytes as u64, *WINDOW);
}

fn give_back_after(bytes: u64, window: u64) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static FREED: AtomicU64 = AtomicU64::new(0);
    if FREED.fetch_add(bytes, Ordering::Relaxed) + bytes < window {
        return;
    }
    FREED.store(0, Ordering::Relaxed);
    if allocator_slack_bytes() >= window {
        purge_allocator();
    }
}

/// Less than this is not worth a walk through every arena.
const WORTH_A_PURGE: u64 = 4 << 20;

/// Give the free pages of both allocators back before they close a node to new
/// cells or evict one. It walks every arena, so it runs on a blocking thread,
/// and only when enough would return.
/// Returns what the allocators kept.
///
/// [`trim_c_heap_if_retained`] is not enough for the C allocator. It waits until
/// the free lists have grown, and pages that were given back, used and freed again
/// count as free before and after. A pod of 256 MiB that read large values kept 80
/// MB of them so, and opened no cell for them.
pub fn give_back_free_pages() -> Option<u64> {
    let kept = purge_if_retained();
    let c_free = libc_malloc_stats().map_or(0, |stats| stats.free_bytes);
    if c_free < WORTH_A_PURGE {
        return kept;
    }
    trim_c_heap();
    Some(kept.unwrap_or(0) + c_free)
}

/// The part of jemalloc. Returns what it kept.
fn purge_if_retained() -> Option<u64> {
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
        assert_eq!(read("arena.0.dirty_decay_ms\0"), 10_000);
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

    /// The free lists of the C allocator are as long as at the last trim, but their
    /// pages were used since then.
    #[cfg(target_os = "linux")]
    #[test]
    fn pages_that_the_c_allocator_used_again_go_back_too() {
        const BYTES: usize = 64 << 10;
        const COUNT: usize = 2048;
        // For the clock of the trim.
        crate::asyncrt::unit_test_runtime();
        // Every other one stays, so that no arena shrinks by itself.
        // SAFETY: each buffer is written within its size, and freed once.
        unsafe {
            let fill = || -> Vec<*mut libc::c_void> {
                let one = |_| {
                    let buffer = libc::malloc(BYTES);
                    assert!(!buffer.is_null());
                    std::ptr::write_bytes(buffer.cast::<u8>(), 1, BYTES);
                    buffer
                };
                (0..COUNT).map(one).collect()
            };
            let free = |buffers: &[*mut libc::c_void], odd: usize| {
                let some = buffers.iter().skip(odd).step_by(2);
                some.for_each(|buffer| libc::free(*buffer));
            };
            let first = fill();
            free(&first, 0);
            trim_c_heap_if_retained();
            let second = fill();
            free(&second, 0);
            assert_eq!(trim_c_heap_if_retained(), None);
            // Not the memory of the process: other tests allocate and free meanwhile.
            let resident = || -> usize {
                let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
                let freed = second.iter().step_by(2);
                freed
                    .map(|buffer| {
                        let from = (*buffer as usize).next_multiple_of(page);
                        let pages = (*buffer as usize + BYTES - from) / page;
                        let mut resident = vec![0_u8; pages];
                        // An error says that the pages are not even mapped any more.
                        libc::mincore(from as *mut _, pages * page, resident.as_mut_ptr());
                        resident.iter().filter(|page| **page & 1 == 1).count() * page
                    })
                    .sum()
            };
            let before = resident();
            assert!(give_back_free_pages().is_some());
            let after = resident();
            assert!(after + (32 << 20) < before, "{before} {after}");
            free(&first, 1);
            free(&second, 1);
        }
    }

    /// The unit tests run on the allocator of the system, so this one asks
    /// jemalloc itself.
    #[test]
    fn freed_buffers_go_back_to_the_kernel_at_once() {
        // jemalloc itself gives back 8 MiB and more in one piece, so every other
        // buffer stays.
        const BYTES: usize = 1 << 20;
        const COUNT: usize = 256;
        let layout = Layout::from_size_align(BYTES, 4096).unwrap();
        // SAFETY: each buffer is written within its layout, and freed once.
        let buffers = unsafe {
            let buffers: Vec<*mut u8> = (0..2 * COUNT)
                .map(|_| {
                    let buffer = tikv_jemallocator::Jemalloc.alloc(layout);
                    assert!(!buffer.is_null());
                    buffer.write_bytes(1, BYTES);
                    buffer
                })
                .collect();
            for buffer in buffers.iter().step_by(2) {
                tikv_jemallocator::Jemalloc.dealloc(*buffer, layout);
            }
            buffers
        };
        let freed = (COUNT * BYTES) as u64;
        let kept = allocator_slack_bytes();
        assert!(kept >= freed / 2, "{kept}");
        give_back_after(freed, freed / 16);
        let kept = allocator_slack_bytes();
        assert!(kept < freed / 8, "{kept}");
        // Nothing is left that a purge before a decision would return.
        assert!(purge_if_retained().is_none_or(|kept| kept < freed / 8));
        for buffer in buffers.iter().skip(1).step_by(2) {
            // SAFETY: these are the buffers that were not freed above.
            unsafe { tikv_jemallocator::Jemalloc.dealloc(*buffer, layout) };
        }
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
