// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! When an isolate has to collect for the buffers that it no longer uses.
//!
//! The bytes of an `ArrayBuffer` are outside of the heap of V8. V8 counts them, and
//! collects when one isolate has 64 MiB more of them than before. It knows nothing of the
//! other isolates or of the size of the node: two that wait at 60 MiB each fill a
//! container of 256 MiB with memory that nobody uses, and an isolate that has nothing to
//! do never collects.
//!
//! One rule for the node takes their place. A buffer is suspect until two collections
//! have found it in use, [`APART_US`] from each other: both can run in the middle of a
//! request, whose buffers die right after it. When the suspect bytes of all isolates together are over
//! [`limit`], the isolate that ends its turn collects if it has at least the average of
//! them, so the one with the most always does.
//!
//! An isolate that has had no turn for [`QUIET_US`] collects once more, because what was
//! in use under load is mostly dead then. [`crate::runtime::RuntimeManager`] gives it the
//! turn for that, and also the one with the most suspect bytes when it is idle. An isolate
//! that waits in an `await` is idle too.
//!
//! A turn that does not end is left to the rule of V8, which holds inside of a turn too.
//!
//! A heap full of live objects takes long to collect. So the next collection waits for
//! ten times as long as the last one took, or for twice as long when the suspect bytes are
//! over double the limit, because then the node is in danger.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::OnceLock;

const QUIET_US: u64 = 1_000_000;
/// Longer than an ordinary request takes.
const APART_US: u64 = 250_000;
/// Fewer bytes are not worth a collection of a quiet isolate.
const WORTH_BYTES: usize = 4 << 20;

/// What all isolates of the process have.
struct Node {
    suspect: AtomicUsize,
    isolates: AtomicUsize,
}

static NODE: Node = Node {
    suspect: AtomicUsize::new(0),
    isolates: AtomicUsize::new(0),
};

/// The suspect bytes that all isolates may have together. See [`note_used`].
fn limit() -> usize {
    LIMIT.load(Ordering::Relaxed)
}

static LIMIT: AtomicUsize = AtomicUsize::new(LEAST_BYTES);

/// Near the end of the memory.
const LEAST_BYTES: usize = 8 << 20;
/// With all the room of a large node: more waiting saves no collection worth its price.
const MOST_BYTES: usize = 256 << 20;

/// The limit follows the room, several times a second: a quarter of what the node may
/// still use before it sheds. An idle container of 256 MiB has 45 MiB, and a collection
/// costs nothing where nobody needs the memory.
pub(crate) fn note_used(used_bytes: u64) {
    static SETTING: OnceLock<Option<usize>> = OnceLock::new();
    let setting = SETTING.get_or_init(|| {
        // The start of the node has reported a wrong value.
        let megabytes = crate::env_vars::positive::<usize>("CELLD_BUFFER_GARBAGE_MB");
        let megabytes = megabytes.unwrap_or(None);
        megabytes.map(|megabytes| megabytes.saturating_mul(1 << 20))
    });
    let room = crate::machine::room_bytes(used_bytes);
    let limit = setting.unwrap_or_else(|| limit_of(room));
    LIMIT.store(limit, Ordering::Relaxed);
}

fn limit_of(room: u64) -> usize {
    (room / 4).clamp(LEAST_BYTES as u64, MOST_BYTES as u64) as usize
}

/// The buffers of one isolate. Only its own turns write here, except for `asked`.
pub(crate) struct Buffers {
    /// What V8 counted at the end of the last turn.
    external: AtomicUsize,
    /// What the collections have left since `left_us`.
    left: AtomicUsize,
    left_us: AtomicU64,
    /// What was left all that time.
    in_use: AtomicUsize,
    suspect: AtomicUsize,
    collections: AtomicU64,
    /// The end of the last turn, on the monotonic clock in microseconds.
    turned_us: AtomicU64,
    /// When the last collection ended, and the time of the CPU that it took.
    ended_us: AtomicU64,
    took_us: AtomicU64,
    /// Collected since the last turn of its own.
    settled: AtomicBool,
    /// The next turn is there only to collect.
    asked: AtomicBool,
}

impl Buffers {
    pub(crate) fn new() -> Self {
        NODE.isolates.fetch_add(1, Ordering::Relaxed);
        Self {
            external: AtomicUsize::new(0),
            left: AtomicUsize::new(0),
            left_us: AtomicU64::new(0),
            in_use: AtomicUsize::new(0),
            suspect: AtomicUsize::new(0),
            collections: AtomicU64::new(0),
            turned_us: AtomicU64::new(0),
            ended_us: AtomicU64::new(0),
            took_us: AtomicU64::new(0),
            settled: AtomicBool::new(true),
            asked: AtomicBool::new(false),
        }
    }

    /// How often the isolate collected for its buffers.
    pub(crate) fn collections(&self) -> u64 {
        self.collections.load(Ordering::Relaxed)
    }

    /// What V8 counted at the end of the last turn, or after a collection.
    pub(crate) fn external(&self) -> usize {
        self.external.load(Ordering::Relaxed)
    }

    /// The bytes for which an idle isolate has to get a turn.
    pub(crate) fn waiting(&self, now_us: u64) -> Option<usize> {
        if !self.may_collect(now_us) {
            return None;
        }
        let external = self.external.load(Ordering::Relaxed);
        let quiet = now_us.saturating_sub(self.turned_us.load(Ordering::Relaxed)) >= QUIET_US;
        if quiet && external >= WORTH_BYTES && !self.settled.load(Ordering::Relaxed) {
            return Some(external);
        }
        let suspect = self.suspect.load(Ordering::Relaxed);
        (suspect > 0 && NODE.suspect.load(Ordering::Relaxed) > limit()).then_some(suspect)
    }

    /// The next turn collects, whatever it finds.
    pub(crate) fn ask(&self) {
        self.asked.store(true, Ordering::Relaxed);
    }

    /// At the end of a turn, with what V8 counts now. Whether this isolate collects.
    pub(crate) fn look(&self, external: usize, now_us: u64) -> bool {
        self.external.store(external, Ordering::Relaxed);
        // V8 can have collected by itself.
        let in_use = self.in_use.fetch_min(external, Ordering::Relaxed);
        self.set_suspect(external - in_use.min(external));
        if self.asked.swap(false, Ordering::Relaxed) {
            return true;
        }
        self.settled.store(false, Ordering::Relaxed);
        self.turned_us.store(now_us, Ordering::Relaxed);
        let node = NODE.suspect.load(Ordering::Relaxed);
        let isolates = NODE.isolates.load(Ordering::Relaxed);
        node > limit()
            && self
                .suspect
                .load(Ordering::Relaxed)
                .saturating_mul(isolates)
                >= node
            && self.may_collect(now_us)
    }

    /// After a collection that left so many bytes and took so much time of the CPU. In a
    /// container with a part of a CPU the clock also counts the time without one, which
    /// can be fifty times as long.
    pub(crate) fn collected(&self, external: usize, took_us: u64, now_us: u64) {
        self.collections.fetch_add(1, Ordering::Relaxed);
        self.external.store(external, Ordering::Relaxed);
        let before = self.left.load(Ordering::Relaxed);
        // All that was left before is still there, up to a small rest.
        if before > 0 && external >= before - before / 8 {
            if now_us.saturating_sub(self.left_us.load(Ordering::Relaxed)) >= APART_US {
                self.in_use.store(before.min(external), Ordering::Relaxed);
                self.left.store(external, Ordering::Relaxed);
                self.left_us.store(now_us, Ordering::Relaxed);
            }
        } else {
            self.left.store(external, Ordering::Relaxed);
            self.left_us.store(now_us, Ordering::Relaxed);
        }
        self.set_suspect(external - self.in_use.load(Ordering::Relaxed).min(external));
        let quiet = now_us.saturating_sub(self.turned_us.load(Ordering::Relaxed)) >= QUIET_US;
        self.settled.store(quiet, Ordering::Relaxed);
        self.took_us.store(took_us, Ordering::Relaxed);
        self.ended_us.store(now_us, Ordering::Relaxed);
    }

    /// The node can come into danger after the last collection, so this is asked anew each
    /// time.
    fn may_collect(&self, now_us: u64) -> bool {
        let danger = NODE.suspect.load(Ordering::Relaxed) > limit().saturating_mul(2);
        self.has_waited(danger, now_us)
    }

    fn has_waited(&self, danger: bool, now_us: u64) -> bool {
        let times = if danger { 2 } else { 10 };
        let took_us = self.took_us.load(Ordering::Relaxed);
        now_us >= self.ended_us.load(Ordering::Relaxed) + times * took_us
    }

    fn set_suspect(&self, suspect: usize) {
        let before = self.suspect.swap(suspect, Ordering::Relaxed);
        NODE.suspect.fetch_add(suspect, Ordering::Relaxed);
        NODE.suspect.fetch_sub(before, Ordering::Relaxed);
    }
}

impl Drop for Buffers {
    fn drop(&mut self) {
        self.set_suspect(0);
        NODE.isolates.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;
    const MS: u64 = 1_000;

    #[test]
    fn a_buffer_is_in_use_when_two_collections_have_left_it() {
        let buffers = Buffers::new();
        let suspect = || buffers.suspect.load(Ordering::Relaxed) / MIB;
        let collected = |mib: usize, ms: u64| {
            buffers.collected(mib * MIB, MS, ms * MS);
            suspect()
        };
        buffers.look(50 * MIB, 0);
        // These run in the middle of a request, and then it is over.
        assert_eq!(collected(30, 10), 30);
        assert_eq!(collected(30, 30), 30);
        assert_eq!(collected(20, 50), 20);
        assert_eq!(collected(20, 290), 20);
        assert_eq!(collected(20, 310), 0);
        // What comes later is suspect again, and what V8 frees by itself is not.
        buffers.look(28 * MIB, 320 * MS);
        assert_eq!(suspect(), 8);
        buffers.look(5 * MIB, 330 * MS);
        assert_eq!(suspect(), 0);
    }

    #[test]
    fn the_limit_follows_the_room() {
        let limits = [0, 40, 200, 700, 60_000].map(|mib| limit_of(mib << 20) / MIB);
        assert_eq!(limits, [8, 10, 50, 175, 256]);
    }

    #[test]
    fn a_quiet_isolate_collects_once() {
        let buffers = Buffers::new();
        buffers.look(20 * MIB, MS);
        buffers.collected(20 * MIB, MS, 2 * MS);
        buffers.collected(20 * MIB, MS, 301 * MS);
        let later = MS + QUIET_US;
        assert_eq!(buffers.waiting(later - 1), None);
        assert_eq!(buffers.waiting(later), Some(20 * MIB));
        buffers.ask();
        assert!(buffers.look(20 * MIB, later));
        buffers.collected(20 * MIB, MS, later + MS);
        assert_eq!(buffers.waiting(later + 60 * QUIET_US), None);
        // Until its next turn.
        buffers.look(20 * MIB, 2 * later);
        assert!(buffers.waiting(2 * later + QUIET_US).is_some());
    }

    #[test]
    fn a_long_collection_puts_the_next_one_off() {
        let buffers = Buffers::new();
        buffers.look(3 * MIB, 0);
        buffers.collected(3 * MIB, 100 * MS, 100 * MS);
        for (danger, from) in [(false, 1_100 * MS), (true, 300 * MS)] {
            assert!(!buffers.has_waited(danger, from - 1));
            assert!(buffers.has_waited(danger, from));
        }
    }
}
