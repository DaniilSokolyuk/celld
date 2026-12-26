// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An isolate that would take the node with it ends alone.
//!
//! Cloudflare ends an isolate at 128 MB of heap and buffers together. celld lets it have
//! more while the node has room: a turn may use a second time the limit of the heap, and
//! buffers have no limit. In a container of 256 MiB that is all of it, and the kernel kills
//! the node with every object on it. So near the end of the memory the limit of Cloudflare
//! holds:
//!
//! - V8 asks for the memory of an ordinary `ArrayBuffer` here ([`allocator`]). When the node gets
//!   short, the isolate looks at what it has as soon as the call is done, and ends if that
//!   is over its limit after a collection. A large buffer for which there is no room at all
//!   is refused. V8 then collects and asks again, and at last throws a `RangeError`.
//! - A heap that comes to its limit gets only as much more as the node has
//!   ([`heap_may_grow`]).
//! - The sampler of the node looks for one that holds too much and does nothing.
//!
//! Three kinds go past this: a resizable `ArrayBuffer` and the memory of WebAssembly, which
//! V8 takes from the kernel itself, and a `SharedArrayBuffer`, which it does not count to an
//! isolate. An application can still fill a node with them.
//!
//! The host has the memory of its own buffers already, so none of them is refused, but the
//! isolate looks after a large one too ([`is_short_with`]). The host never calls
//! `v8::ArrayBuffer::new` for a length from outside: V8 ends the process when it gets none.

use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use crate::js::HeapLimitState;

/// Smaller buffers are never refused.
const LARGE_BYTES: usize = 1 << 20;
/// No memory has smaller pages.
const PAGE_BYTES: usize = 4096;

/// Where the memory of the node ends: at the limit of its container or at
/// `CELLD_MEMORY_LIMIT_MB`, the smaller one. `None` without either. `CELLD_MAX_RSS_MB` is
/// not the end: the node sheds there, and an object can still have its answer.
static LIMIT: LazyLock<Option<u64>> = LazyLock::new(|| {
    // The start of the node has reported a wrong value.
    let configured = crate::env_vars::positive::<u64>("CELLD_MEMORY_LIMIT_MB").unwrap_or(None);
    let configured = configured.map(|megabytes| megabytes.saturating_mul(1 << 20));
    let container = crate::memory::cgroup_limit_bytes();
    container.into_iter().chain(configured).min()
});

/// The node is short with less than this. A value of 25 MiB is there several times.
fn near(limit: u64) -> u64 {
    (limit / 8).clamp(16 << 20, 128 << 20)
}

/// What the kernel has counted last. The sampler of the node keeps it new.
static USED: AtomicU64 = AtomicU64::new(0);

pub(crate) fn note_used(used_bytes: u64) {
    USED.store(used_bytes, Ordering::Relaxed);
}

/// The large buffers that threads make at this moment. The kernel counts a page when
/// somebody writes to it, so each of them would find the same room.
static ARRIVING: AtomicU64 = AtomicU64::new(0);

/// The buffers of all isolates.
static HELD: AtomicU64 = AtomicU64::new(0);

/// What the node has left, and how much of it is the end.
fn left() -> Option<(u64, u64)> {
    let limit = (*LIMIT)?;
    let used = crate::memory::sample_cgroup()
        .and_then(|sample| sample.cgroup_unreclaimable_bytes)
        .unwrap_or_else(crate::memory::resident_bytes);
    note_used(used);
    let used = used.saturating_add(ARRIVING.load(Ordering::Relaxed));
    Some((limit.saturating_sub(used), near(limit)))
}

/// Whether the node is near the end of its memory.
pub fn is_short() -> bool {
    left().is_some_and(|(left, near)| left < near)
}

/// How much more a heap at its limit may take, up to `most`.
pub(crate) fn heap_may_grow(most: usize) -> usize {
    let more = left().map_or(u64::MAX, |(left, near)| left.saturating_sub(near));
    usize::try_from(more).unwrap_or(usize::MAX).min(most)
}

/// Bytes of small buffers since the kernel was last asked, and how many may pass until it
/// is asked again. The question takes longer than a small buffer.
static SINCE: AtomicU64 = AtomicU64::new(0);
static UNASKED: AtomicU64 = AtomicU64::new(0);

/// Whether the node is short after one more small buffer.
fn is_short_after(bytes: u64) -> bool {
    let since = SINCE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    if LIMIT.is_none() || since < UNASKED.load(Ordering::Relaxed) {
        return false;
    }
    let Some((left, near)) = left() else {
        return false;
    };
    SINCE.store(0, Ordering::Relaxed);
    let unasked = (left.saturating_sub(near) / 2).max(LARGE_BYTES as u64);
    UNASKED.store(unasked, Ordering::Relaxed);
    left < near
}

/// Bytes on their way to one isolate.
struct Arriving(u64);

impl Arriving {
    fn new(bytes: usize) -> Self {
        ARRIVING.fetch_add(bytes as u64, Ordering::Relaxed);
        Self(bytes as u64)
    }

    /// What is left and how much of it is the end, or `None` where half of the node is free
    /// even if every buffer was counted twice.
    fn left(&self, limit: u64) -> Option<(u64, u64)> {
        let known = [&USED, &HELD, &ARRIVING].map(|bytes| bytes.load(Ordering::Relaxed));
        match known.iter().sum::<u64>() < limit / 2 {
            true => None,
            false => left(),
        }
    }
}

impl Drop for Arriving {
    fn drop(&mut self) {
        ARRIVING.fetch_sub(self.0, Ordering::Relaxed);
    }
}

/// Whether the node is short with a large buffer that the host has just made for an isolate.
pub(crate) fn is_short_with(bytes: usize) -> bool {
    let Some(limit) = LIMIT.filter(|_| bytes >= LARGE_BYTES) else {
        return false;
    };
    // The sampler comes a few times a second, and a loop can make many until then.
    USED.fetch_add(bytes as u64, Ordering::Relaxed);
    Arriving::new(0)
        .left(limit)
        .is_some_and(|(left, near)| left < near)
}

/// The buffers of one isolate.
pub(crate) struct Guard {
    /// The state of the isolate, which lives as long as the isolate does.
    heap: AtomicPtr<HeapLimitState>,
    /// The isolate looks when it can.
    asked: AtomicBool,
}

impl Guard {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            heap: AtomicPtr::default(),
            asked: AtomicBool::new(false),
        })
    }

    pub(crate) fn watch(&self, heap: &Arc<HeapLimitState>) {
        let heap = Arc::as_ptr(heap).cast_mut();
        self.heap.store(heap, Ordering::Release);
    }

    pub(crate) fn is_asked(&self) -> bool {
        self.asked.load(Ordering::Relaxed)
    }

    pub(crate) fn looked(&self) {
        self.asked.store(false, Ordering::Relaxed);
    }

    fn look_soon(&self) {
        // SAFETY: V8 asks for memory only while the isolate is there, and the state goes
        // after it. There is none yet while the isolate starts.
        let heap = unsafe { self.heap.load(Ordering::Acquire).as_ref() };
        if let Some(heap) = heap.filter(|_| !self.asked.swap(true, Ordering::Relaxed)) {
            heap.look_soon();
        }
    }

    /// The memory of one buffer from `get`, or null if there is no room.
    fn give(&self, bytes: usize, get: impl FnOnce(usize) -> *mut c_void) -> *mut c_void {
        let limit = LIMIT.filter(|_| bytes >= LARGE_BYTES);
        let data = match limit {
            None => {
                if is_short_after(bytes as u64) {
                    self.look_soon();
                }
                get(bytes.max(1))
            }
            Some(limit) => {
                let arriving = Arriving::new(bytes);
                if let Some((left, near)) = arriving.left(limit) {
                    if left < near {
                        self.look_soon();
                    }
                    if left < near / 2 {
                        // V8 collects now and asks again.
                        return std::ptr::null_mut();
                    }
                }
                let data = get(bytes);
                make_real(data.cast(), bytes);
                data
            }
        };
        if !data.is_null() {
            HELD.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        data
    }
}

/// Write to each page, so that the kernel counts it before the next one asks. Whoever makes
/// a large buffer writes to it anyway.
fn make_real(data: *mut u8, bytes: usize) {
    if data.is_null() {
        return;
    }
    for at in (0..bytes).step_by(PAGE_BYTES) {
        // SAFETY: `at` is inside of the new block, which is zero or has no value yet.
        unsafe { data.add(at).write_volatile(0) };
    }
}

unsafe extern "C" fn zeroed(guard: &Guard, bytes: usize) -> *mut c_void {
    // SAFETY: `calloc` has no condition.
    guard.give(bytes, |bytes| unsafe { libc::calloc(1, bytes) })
}

unsafe extern "C" fn uninitialized(guard: &Guard, bytes: usize) -> *mut c_void {
    // SAFETY: `malloc` has no condition.
    guard.give(bytes, |bytes| unsafe { libc::malloc(bytes) })
}

unsafe extern "C" fn free(_: &Guard, data: *mut c_void, bytes: usize) {
    HELD.fetch_sub(bytes as u64, Ordering::Relaxed);
    // SAFETY: V8 gives back what it got above, once.
    unsafe { libc::free(data) };
}

unsafe extern "C" fn drop_guard(guard: *const Guard) {
    // SAFETY: this is the reference that `allocator` gave away.
    drop(unsafe { Arc::from_raw(guard) });
}

/// The allocator of one isolate for its buffers. A buffer can outlive the isolate, and
/// keeps the allocator then.
pub(crate) fn allocator(guard: &Arc<Guard>) -> v8::UniqueRef<v8::Allocator> {
    static CALLS: v8::RustAllocatorVtable<Guard> = v8::RustAllocatorVtable {
        allocate: zeroed,
        allocate_uninitialized: uninitialized,
        free,
        drop: drop_guard,
    };
    // SAFETY: the handle is a reference of its own, and `drop_guard` gives it back.
    unsafe { v8::new_rust_allocator(Arc::into_raw(guard.clone()), &CALLS) }
}
