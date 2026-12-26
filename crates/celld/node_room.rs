// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An isolate that would take the node with it ends alone.
//!
//! Cloudflare ends an isolate at 128 MB of heap and buffers together. celld lets it have
//! more while the node has room: a turn may use a second time the limit of the heap, and
//! buffers have no limit. In a container of 256 MiB that is all of it, and the kernel kills
//! the node with every object on it. So near the end of the memory the limit of Cloudflare
//! holds:
//!
//! - V8 asks for the memory of each `ArrayBuffer` here ([`allocator`]). When the node gets
//!   short, the isolate looks at what it has as soon as the call is done, and ends if that
//!   is over its limit after a collection. A large buffer for which there is no room at all
//!   is refused. V8 then collects and asks again, and at last throws a `RangeError`.
//! - A heap that comes to its limit gets only as much more as the node has
//!   ([`heap_may_grow`]).
//! - The sampler of the node looks for one that holds too much and does nothing.
//!
//! The host makes its own buffers in another way, so none of them is refused: V8 ends the
//! process for that.

use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use crate::js::HeapLimitState;

/// Smaller buffers are never refused.
const LARGE_BYTES: usize = 1 << 20;
/// What stays for the rest of the node when a buffer is refused.
const LAST_BYTES: u64 = 8 << 20;

/// What the node may use, or `None` without a limit.
static LIMIT: LazyLock<Option<u64>> = LazyLock::new(crate::memory::limit_bytes);

/// The node is short with less than this. A value of 25 MiB is there several times.
fn near(limit: u64) -> u64 {
    (limit / 8).clamp(16 << 20, 128 << 20)
}

/// What the node has left, and how much of it is the end.
fn left() -> Option<(u64, u64)> {
    let limit = (*LIMIT)?;
    let used = crate::memory::sample_cgroup()
        .and_then(|sample| sample.cgroup_unreclaimable_bytes)
        .unwrap_or_else(crate::memory::resident_bytes);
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

/// Whether the node is short, or will be when an isolate writes to all that it has. The
/// kernel gives a page only when somebody writes to it.
pub(crate) fn is_short_with(held: usize) -> bool {
    let Some((left, near)) = left() else {
        return false;
    };
    let limit = LIMIT.unwrap_or(u64::MAX);
    left < near || (held as u64).saturating_add(2 * near) > limit
}

/// Bytes since the kernel was last asked, and how many may pass until it is asked again.
/// The question takes longer than a small buffer.
static SINCE: AtomicU64 = AtomicU64::new(0);
static UNASKED: AtomicU64 = AtomicU64::new(0);

/// What is left after one more buffer, and how much of it is the end. `None` if there is
/// enough.
fn left_after(bytes: u64) -> Option<(u64, u64)> {
    (*LIMIT)?;
    let since = SINCE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    if since < UNASKED.load(Ordering::Relaxed) {
        return None;
    }
    let (left, near) = left()?;
    SINCE.store(bytes, Ordering::Relaxed);
    let unasked = (left.saturating_sub(near) / 2).max(LARGE_BYTES as u64);
    UNASKED.store(unasked, Ordering::Relaxed);
    Some((left.saturating_sub(bytes), near))
}

/// The buffers of one isolate.
pub(crate) struct Guard {
    held: AtomicUsize,
    /// The state of the isolate, which lives as long as the isolate does.
    heap: AtomicPtr<HeapLimitState>,
    /// The isolate looks when it can.
    asked: AtomicBool,
}

impl Guard {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            held: AtomicUsize::new(0),
            heap: AtomicPtr::default(),
            asked: AtomicBool::new(false),
        })
    }

    pub(crate) fn watch(&self, heap: &Arc<HeapLimitState>) {
        let heap = Arc::as_ptr(heap).cast_mut();
        self.heap.store(heap, Ordering::Release);
    }

    pub(crate) fn looked(&self) {
        self.asked.store(false, Ordering::Relaxed);
    }

    /// Whether the isolate may have the buffer.
    fn admit(&self, bytes: usize) -> bool {
        let held = self.held.load(Ordering::Relaxed).saturating_add(bytes);
        let (mut look, mut refuse) = (false, false);
        if let Some((left, near)) = left_after(bytes as u64) {
            look = left < near;
            refuse = left < LAST_BYTES && bytes >= LARGE_BYTES;
        }
        // Buffers that nobody has written to yet are in no number of the kernel.
        look |= bytes >= LARGE_BYTES
            && LIMIT.is_some_and(|limit| held as u64 + 2 * near(limit) > limit);
        if look && !self.asked.swap(true, Ordering::Relaxed) {
            // SAFETY: V8 asks for memory only while the isolate is there, and the state
            // goes after it.
            if let Some(heap) = unsafe { self.heap.load(Ordering::Acquire).as_ref() } {
                heap.look_soon();
            }
        }
        if refuse {
            // V8 collects now and asks again.
            UNASKED.store(0, Ordering::Relaxed);
        }
        !refuse
    }

    unsafe fn give(&self, bytes: usize, get: impl FnOnce(usize) -> *mut c_void) -> *mut c_void {
        if !self.admit(bytes) {
            return std::ptr::null_mut();
        }
        let data = get(bytes.max(1));
        if !data.is_null() {
            self.held.fetch_add(bytes, Ordering::Relaxed);
        }
        data
    }
}

unsafe extern "C" fn zeroed(guard: &Guard, bytes: usize) -> *mut c_void {
    // SAFETY: `calloc` has no other condition.
    unsafe { guard.give(bytes, |bytes| libc::calloc(1, bytes)) }
}

unsafe extern "C" fn uninitialized(guard: &Guard, bytes: usize) -> *mut c_void {
    // SAFETY: `malloc` has no other condition.
    unsafe { guard.give(bytes, |bytes| libc::malloc(bytes)) }
}

unsafe extern "C" fn free(guard: &Guard, data: *mut c_void, bytes: usize) {
    guard.held.fetch_sub(bytes, Ordering::Relaxed);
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
