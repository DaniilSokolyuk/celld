//! How deep the statements of a virtual table may run inside each other.
//!
//! `sqlite/celld_sqlite_guard.h` asks here before each statement that runs inside
//! another one. It holds for every connection of the process.

use std::cell::Cell;
use std::ffi::{c_char, c_int, CStr};

/// What must be left of the stack for one more statement. The deepest that SQLite
/// itself goes with the limits of a cell is JSON in 1,000 levels, 180 KiB. A thread of
/// the node has 2 MiB, of which JavaScript takes at most 984 KiB.
pub const LEFT: usize = 512 * 1024;

const TOO_DEEP: &CStr =
    c"the SQL statement ran too many statements inside each other and was undone";

extern "C" {
    /// Only a SQLite with `sqlite/celld_sqlite_guard.h` has this symbol.
    fn celld_sqlite_guard_v3_see_docs_building_md(
        stack_is_short: extern "C" fn() -> c_int,
        error: *const c_char,
    );
}

thread_local! {
    /// Below this address the stack of the thread is short. The thread is asked once.
    static SHORT: usize = lowest_address().map_or(0, |lowest| lowest + LEFT);
    static REFUSED: Cell<bool> = const { Cell::new(false) };
}

/// The node calls this at its start, and every place that opens the database of a cell
/// calls it too, for tests and tools. A build that has lost
/// the guards of SQLite fails at the link: a linker says nothing of a symbol that is
/// missing in code which it drops, and this code stays.
pub fn guard() {
    // SAFETY: both arguments live as long as the process.
    unsafe { celld_sqlite_guard_v3_see_docs_building_md(stack_is_short, TOO_DEEP.as_ptr()) }
}

/// Whether a statement of this thread was refused since the last [`forget`], and how
/// that is said.
pub fn refused() -> Option<&'static str> {
    REFUSED.get().then(|| TOO_DEEP.to_str().expect("ASCII"))
}

pub fn forget() {
    REFUSED.set(false);
}

extern "C" fn stack_is_short() -> c_int {
    let here = 0_u8;
    let short = SHORT.with(|short| std::ptr::from_ref(&here).addr() < *short);
    if short {
        REFUSED.set(true);
    }
    c_int::from(short)
}

#[cfg(target_os = "macos")]
fn lowest_address() -> Option<usize> {
    // SAFETY: both only read the description of the calling thread.
    let (highest, size) = unsafe {
        let thread = libc::pthread_self();
        (
            libc::pthread_get_stackaddr_np(thread),
            libc::pthread_get_stacksize_np(thread),
        )
    };
    highest.addr().checked_sub(size)
}

#[cfg(target_os = "linux")]
fn lowest_address() -> Option<usize> {
    let mut attributes = std::mem::MaybeUninit::uninit();
    let mut lowest = std::ptr::null_mut();
    let mut size = 0;
    // SAFETY: the attributes are read only after they have been filled in, and freed.
    unsafe {
        if libc::pthread_getattr_np(libc::pthread_self(), attributes.as_mut_ptr()) != 0 {
            return None;
        }
        let read = libc::pthread_attr_getstack(attributes.as_ptr(), &mut lowest, &mut size);
        libc::pthread_attr_destroy(attributes.as_mut_ptr());
        (read == 0).then(|| lowest.addr())
    }
}
