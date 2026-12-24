// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! How much memory the page caches of SQLite may hold together.
//!
//! Each connection has a cache of its own, up to 2 MB, and SQLite limits none of
//! them by the others. In a small container with many databases their sum brought
//! the node to the size at which it sheds cells. That costs an upload and a restore
//! for each cell, to keep pages that nobody had read for minutes.
//!
//! The caches may take what the rest of the process leaves free below that size,
//! and nothing happens before. The rest counts with its peak in this window and
//! the last one, not with its present size, so that the caches do not grow into
//! the room of a burst that can come again. The idea is from ClickHouse
//! (`src/Common/PageCache.cpp`, `autoResize`).

/// The time over which a peak of the other memory counts.
const WINDOW_MS: u64 = 30_000;

/// What the caches keep at least: two of them in full.
const MINIMUM_BYTES: u64 = 4 << 20;

/// The share of the memory that stays free below the size at which the node sheds
/// cells, so that the caches give way first.
const RESERVE_SHARE: u64 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageCache {
    maximum_bytes: u64,
    /// What the caches and the rest of the process may hold together.
    room_bytes: u64,
    window_started_ms: u64,
    /// The peaks of the last window and of this one.
    peaks: [u64; 2],
}

impl PageCache {
    /// `ceiling_bytes` is the size at which the node begins to shed cells, and
    /// `maximum_mb` the setting of the operator: `Some(0)` turns the limit off.
    /// `None` as a result limits nothing.
    pub fn new(
        memory_bytes: Option<u64>,
        ceiling_bytes: Option<u64>,
        maximum_mb: Option<u64>,
    ) -> Option<Self> {
        if maximum_mb == Some(0) {
            return None;
        }
        let ceiling_bytes = ceiling_bytes?;
        let reserve = memory_bytes.unwrap_or(ceiling_bytes) / RESERVE_SHARE;
        let maximum = maximum_mb.map_or(u64::MAX, |mb| mb.saturating_mul(1 << 20));
        Some(Self {
            maximum_bytes: maximum.max(MINIMUM_BYTES),
            room_bytes: ceiling_bytes.saturating_sub(reserve),
            window_started_ms: 0,
            peaks: [0; 2],
        })
    }

    /// The bytes that the caches may hold now. `used_bytes` is the memory of the
    /// process with the caches, which hold `cached_bytes`.
    pub fn target(&mut self, now_ms: u64, used_bytes: u64, cached_bytes: u64) -> u64 {
        if now_ms.saturating_sub(self.window_started_ms) >= WINDOW_MS {
            self.window_started_ms = now_ms;
            self.peaks = [self.peaks[1], 0];
        }
        let others = used_bytes.saturating_sub(cached_bytes);
        self.peaks[1] = self.peaks[1].max(others);
        let peak = self.peaks[0].max(self.peaks[1]);
        self.room_bytes
            .saturating_sub(peak)
            .clamp(MINIMUM_BYTES, self.maximum_bytes)
    }
}

/// Which caches give way so that `excess` bytes and a little more go back.
/// `caches` holds the last use and the size of each. The result is a time: the
/// caches last used before it go, which are the ones that were idle the longest
/// and no more than it takes. One that was used within the last second stays.
pub fn release_before(caches: &mut [(u64, u64)], excess: u64, now_ms: u64) -> Option<u64> {
    const IN_USE_MS: u64 = 1_000;
    caches.sort_unstable();
    // The next page must not start it anew.
    let mut left = excess.saturating_add(excess / 8).saturating_add(1 << 20);
    let mut before_ms = None;
    for &(used_ms, bytes) in caches.iter() {
        if left == 0 || used_ms.saturating_add(IN_USE_MS) > now_ms {
            break;
        }
        left = left.saturating_sub(bytes);
        before_ms = Some(used_ms + 1);
    }
    before_ms
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: u64 = 1 << 20;

    /// A container of 256 MB, which sheds cells at 204 MB. The room is 188.
    fn small() -> PageCache {
        PageCache::new(Some(256 * MB), Some(204 * MB), None).unwrap()
    }

    #[test]
    fn the_caches_get_the_room_that_the_rest_leaves() {
        for (others, target) in [(60, 128), (108, 80), (184, 4), (300, 4)] {
            let target_bytes = small().target(1, (others + 70) * MB, 70 * MB);
            assert_eq!(target_bytes, target * MB, "{others} MB of other memory");
        }
    }

    #[test]
    fn a_burst_counts_until_two_windows_have_passed() {
        let mut cache = small();
        assert_eq!(cache.target(1, 170 * MB, 10 * MB), 28 * MB);
        for (now_ms, target) in [
            (WINDOW_MS - 1, 28),
            (WINDOW_MS + 1, 28),
            (2 * WINDOW_MS, 28),
            (2 * WINDOW_MS + 1, 138),
        ] {
            assert_eq!(
                cache.target(now_ms, 60 * MB, 10 * MB),
                target * MB,
                "{now_ms}"
            );
        }
    }

    /// The caches that go do not change what the others may hold, so a release
    /// does not start the next one, and what it freed does not come back as room.
    #[test]
    fn a_release_does_not_move_the_limit() {
        let mut cache = small();
        for cached in [100, 70, 60, 90] {
            assert_eq!(cache.target(1, (110 + cached) * MB, cached * MB), 78 * MB);
        }
    }

    #[test]
    fn the_operator_sets_a_maximum_or_turns_it_off() {
        assert_eq!(
            PageCache::new(Some(256 * MB), Some(204 * MB), Some(0)),
            None
        );
        assert_eq!(PageCache::new(None, None, None), None);
        let mut own = PageCache::new(Some(256 * MB), Some(204 * MB), Some(32)).unwrap();
        assert_eq!(own.target(1, 80 * MB, 20 * MB), 32 * MB);
    }

    #[test]
    fn the_caches_that_were_idle_the_longest_give_way() {
        let caches = || [9_500, 3_000, 1_000, 2_000, 4_000].map(|used_ms| (used_ms, 2 * MB));
        // Two megabytes and a little more are two caches.
        assert_eq!(release_before(&mut caches(), 2 * MB, 10_000), Some(2_001));
        assert_eq!(release_before(&mut caches(), 1, 10_000), Some(1_001));
        // A cache in use stays, however much there is.
        assert_eq!(release_before(&mut caches(), 90 * MB, 10_000), Some(4_001));
        assert_eq!(release_before(&mut [(9_500, 90 * MB)], MB, 10_000), None);
    }
}
