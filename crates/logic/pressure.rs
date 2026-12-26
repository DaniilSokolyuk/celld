// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Memory-pressure shedding as a pure classifier of a memory sample plus the
//! prior shedding state (the hysteresis latch). No I/O, no clock — the env
//! read that builds the config stays at the edge (`main.rs`), and so does the
//! measurement, which has to ask both the operating system and the allocator.
//!
//! Residency is deliberately *not* here. A node's cell count is a hard cap
//! enforced at admission ([`crate::State::has_capacity`]), self-limiting and
//! known exactly; it is not a resource that needs a proactive walk down. This
//! classifier answers only the other question — "is this node out of memory
//! and must give cells back to recover?" — which a cell count cannot answer.
//! Conflating the two produced the placement churn and the admission wedge;
//! splitting them is what keeps each decision small.

/// Resource watermarks. Built once from the environment by the caller; the
/// core never reads the environment itself. Residency has no watermark here —
/// it is capped at admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct PressureConfig {
    /// The ceiling on the memory the cells hold. This is the ordinary limit,
    /// and `CELLD_MAX_RSS_MB` sets it.
    pub high_bytes: Option<u64>,
    /// An absolute ceiling on the cgroup charge, or process RSS when the
    /// process has no readable cgroup: 95% of the available memory.
    ///
    /// `high_bytes` applies to allocator-adjusted RSS and to the cgroup charge
    /// without file cache after the same allocator adjustment. The adjustment
    /// lets a node recover after a free, and the cgroup measurement includes
    /// kernel charges outside RSS. Neither measurement includes every charge
    /// that the cgroup limit uses.
    ///
    /// This is the floor under that trade. A container reads
    /// `memory.current`, so kernel charges outside process RSS cannot hide
    /// from it. Only the file cache above a reserve is left out
    /// ([`PressureConfig::metric_bytes`]).
    ///
    /// It is a fixed share of the machine and is never derived from
    /// `high_bytes`. A first attempt placed it "at least 125% of the ceiling",
    /// which put it at exactly 100% of the machine for the default ceiling of
    /// 80% -- above anything the kernel would let the process reach, so the
    /// floor did not exist in the configuration that ships. See
    /// [`PressureConfig::from_limits`].
    pub rss_hard_bytes: Option<u64>,
    /// The memory the process can use. A new cell has to leave the reserve
    /// free below it ([`PressureConfig::admits`]). `None` when it is not known
    /// or pressure is off.
    pub limit_bytes: Option<u64>,
}

/// What a node keeps free for the bursts of the cells it already has: a large
/// statement, a restore, a full log buffer. A sample is a second old at worst,
/// and a cell takes this much within one.
const BURST_BYTES: u64 = 48 << 20;

/// The smallest machine whose cache is left out. `None` leaves it out on every
/// one. With a size here, a smaller machine counts its whole cache against the
/// ceilings and keeps no reserve: beside a database larger than its memory it
/// refuses every other cell, and so no burst of theirs can end it.
const CACHE_LEFT_OUT_FROM_BYTES: Option<u64> = None;

/// What a cell takes that no sample shows yet: its heap and its database.
const NEW_CELL_BYTES: u64 = 4 << 20;

/// Which ceilings are currently latched. Each one engages at its own ceiling
/// and releases at its own low watermark, so one crossing can never hold the
/// node against the other's watermark.
///
/// This is two booleans rather than the reported reason, because the reason
/// names only the more serious crossing. Deriving the latches from it lets a
/// hard-cap crossing arm the ordinary ceiling, and then a node stays closed on
/// a ceiling it never crossed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Latches {
    pub memory: bool,
    pub rss_hard: bool,
}

/// Which measurement a walk down is working against.
///
/// The futility stop compares a sample with the one the last cut measured, so
/// it has to know that the two samples are the same measurement. They are not
/// interchangeable: eviction moves the ordinary working-set figure at once and
/// may never move the complete cgroup charge at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
    /// The greater of allocator-adjusted RSS and the allocator-adjusted cgroup
    /// charge without file cache. An eviction can return this memory.
    InUse,
    /// The cgroup charge without the file cache above the reserve, with process
    /// RSS as a host fallback.
    Rss,
}

/// A resource sample — the only input the classifier reads. `resident_cells`
/// is carried so a resource trigger can size its walk down as a proportion of
/// what is actually resident.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Load {
    pub resident_cells: usize,
    /// Reported to peers and operators, never decided on.
    pub rss_bytes: u64,
    /// RSS minus the pages the allocator keeps but nothing uses. This is the
    /// ordinary pressure fallback when no cgroup working set is readable.
    pub in_use_bytes: u64,
    /// The cgroup charge after inactive file pages from `memory.stat` are
    /// removed. Read only where the charge without active ones is not known.
    /// `None` outside a readable Linux memory cgroup.
    pub cgroup_working_set_bytes: Option<u64>,
    /// The complete `memory.current` charge. This is the number the cgroup
    /// limit constrains, including charges that process RSS does not contain.
    /// `None` outside a readable Linux memory cgroup.
    pub cgroup_current_bytes: Option<u64>,
    /// `memory.current` without what the kernel can take back at once: clean file
    /// pages, active ones too, and reclaimable slab. `None` outside a readable Linux memory cgroup.
    pub cgroup_unreclaimable_bytes: Option<u64>,
    /// Memory the node commits to its containers, outside this process.
    ///
    /// A container runs in its own cgroup, a sibling of the node's, so its
    /// memory is in neither the process RSS nor the node's cgroup charge. It
    /// is real memory on the machine all the same, and a container can grow
    /// to its instance-type cap at any moment, so the node counts each
    /// running container's cap as committed. Both measurements add it: the
    /// ordinary ceiling so the node stops taking cells before the machine
    /// fills, and the hard cap so the absolute limit sees the whole charge.
    pub container_reserved_bytes: u64,
    /// How much [`Load::used_bytes`] grew since the sample before. The core
    /// fills it in; whoever measures leaves it zero.
    pub grown_bytes: u64,
}

impl Load {
    /// This sample with its growth since `before`. The first one has none.
    pub fn since(mut self, before: Option<Load>) -> Self {
        self.grown_bytes = before.map_or(0, |before| {
            self.used_bytes().saturating_sub(before.used_bytes())
        });
        self
    }

    /// The memory that the kernel cannot take back at once: the cgroup charge
    /// without clean file cache and reclaimable slab, and what the containers
    /// reserve. The pages that the allocator keeps count, because the kernel
    /// counts them, so the sampler purges them before a node refuses for this.
    ///
    /// The idea is from ClickHouse (`src/Common/MemoryWorker.cpp`).
    pub fn used_bytes(self) -> u64 {
        (self.cgroup_unreclaimable_bytes)
            .or(self.cgroup_current_bytes)
            .unwrap_or(self.rss_bytes)
            .saturating_add(self.container_reserved_bytes)
    }

    /// The ordinary pressure measurement. The cgroup charge contains kernel
    /// charges that process RSS omits. It counts no file cache, active or not:
    /// a database that is read twice is active cache, and no eviction of
    /// another cell returns it. Subtract the same measured allocator slack from
    /// it, or retained pages would recreate the admission wedge through the
    /// cgroup path. The process measurement remains the floor because cgroup
    /// and RSS accounting can differ for shared pages.
    pub fn memory_bytes(self) -> u64 {
        let allocator_slack = self.rss_bytes.saturating_sub(self.in_use_bytes);
        let cgroup_in_use = self
            .cgroup_unreclaimable_bytes
            .or(self.cgroup_working_set_bytes)
            .unwrap_or_default()
            .saturating_sub(allocator_slack);
        self.in_use_bytes
            .max(cgroup_in_use)
            .saturating_add(self.container_reserved_bytes)
    }
}

/// The latch engaged because the memory the cells hold crossed the ceiling.
/// This is the ordinary case, and shedding relieves it.
pub const SHED_MEMORY: &str = "memory";

/// The latch engaged because the cgroup charge, or the RSS fallback, crossed
/// the absolute cap, and file cache does not explain it. The string keeps its
/// established telemetry name, but a Linux container decides it from
/// `memory.current`.
pub const SHED_RSS_HARD: &str = "rss-hard";

impl PressureConfig {
    /// Build the watermarks from the machine and the operator's setting.
    ///
    /// The policy lives here, not at the edge, because it is arithmetic with a
    /// correctness argument and requires explicit validation. The shell only
    /// supplies the two facts it can read: how much memory the process can use, and what
    /// `CELLD_MAX_RSS_MB` says. `None` for the setting means the default, and
    /// `Some(0)` disables pressure shedding altogether.
    ///
    /// The absolute cap is 95% of the machine and is never derived from the
    /// ceiling. A cap derived from the ceiling either lands above the machine
    /// (so it never fires) or below the ceiling (so it fires first on every
    /// sample and the classifier is reading the hard measurement again). Both
    /// have shipped in this file; neither is a floor.
    ///
    /// When the machine size is unknown, the cap falls back to 125% of an
    /// explicit ceiling. That is worse than a share of the machine and better
    /// than no floor at all.
    pub fn from_limits(total_memory_bytes: Option<u64>, max_rss_mb: Option<u64>) -> Self {
        // A watermark of zero is worse than no watermark: every sample crosses
        // it and none can clear it, so the node latches on its first sample and
        // refuses every cell for its lifetime. A machine that reports nothing
        // usable therefore gets no watermark at all. Linux reports 0 for a
        // cgroup limit of `0` and for an unreadable `MemTotal`.
        let usable = |bytes: u64| (bytes > 0).then_some(bytes);
        let high_bytes = match max_rss_mb {
            None => total_memory_bytes.and_then(|total| usable(total / 5 * 4)),
            Some(0) => None,
            Some(megabytes) => usable(megabytes.saturating_mul(1024 * 1024)),
        };
        let rss_hard_bytes = high_bytes.and_then(|high| {
            // `checked_mul`, because the fallback multiplies an operator's
            // number: a saturating multiply followed by a divide would return a
            // cap *below* the ceiling, which is the shape this avoids.
            let fallback = high.checked_mul(5).map_or(u64::MAX, |scaled| scaled / 4);
            let cap = total_memory_bytes
                .and_then(|total| usable(total / 100 * 95))
                .unwrap_or(fallback);
            usable(cap)
        });
        Self {
            high_bytes,
            rss_hard_bytes,
            limit_bytes: high_bytes.and(total_memory_bytes.and_then(usable)),
        }
    }

    fn counts_cache(self) -> bool {
        CACHE_LEFT_OUT_FROM_BYTES.is_some_and(|from| self.limit_bytes.is_some_and(|n| n < from))
    }

    /// Whether there is room for one more cell: what is used, the cells that no
    /// sample shows yet, and a reserve stay below the limit. The reserve is a
    /// fixed floor, or what the use grew by between the last two samples when
    /// that is more: such a burst may go on.
    ///
    /// The latches ask whether the node has to give memory back. This asks
    /// whether it may take more, before it comes to that, so it has no
    /// hysteresis: the next sample answers anew.
    pub fn admits(self, sample: Load, unseen_cells: usize) -> bool {
        self.counts_cache()
            || self.limit_bytes.is_none_or(|limit| {
                // A machine smaller than four floors would never open a cell.
                let reserve = BURST_BYTES.min(limit / 4).max(sample.grown_bytes);
                let unseen = NEW_CELL_BYTES.saturating_mul(unseen_cells as u64);
                let used = sample.used_bytes();
                used.saturating_add(reserve).saturating_add(unseen) < limit
            })
    }

    /// Whether one more cell has room below the lines at which a walk down begins, beside
    /// those that no sample shows yet. The walk goes on until a fifth is free, and that can
    /// take longer than a cell waits: a request that came at its beginning was refused,
    /// though its room was there after a few seconds.
    ///
    /// A cell counts here with what those that are open take on average, the base of the
    /// process with it. Cells larger than the room below the line would bring the node back
    /// over it one after the other, and the walk would never end.
    pub fn has_room_in_a_walk(self, sample: Load, unseen_cells: usize) -> bool {
        let average = sample.used_bytes() / sample.resident_cells.max(1) as u64;
        let needs = (NEW_CELL_BYTES.max(average)).saturating_mul(unseen_cells as u64 + 1);
        let fits = |line: Option<u64>, metric| {
            line.is_none_or(|line| self.metric_bytes(sample, metric).saturating_add(needs) < line)
        };
        fits(self.high_bytes, Metric::InUse) && fits(self.rss_hard_bytes, Metric::Rss)
    }

    /// Whether the room for one more cell went since `before`, the sample that
    /// the core decides by. It must not wait for the next regular one then.
    pub fn ran_out(self, before: Load, now: Load) -> bool {
        self.admits(before, 0) && !self.admits(now.since(Some(before)), 0)
    }

    /// Whether this sample refuses a cell or evicts one. The sampler asks
    /// before it hands the sample on: free pages of the allocator are no reason
    /// for either, so it purges them first and measures again.
    pub fn closes(self, sample: Load, shedding: bool) -> bool {
        let was = Latches {
            memory: shedding,
            rss_hard: shedding,
        };
        !self.admits(sample, 0) || self.classify(sample, was).1.is_some()
    }

    /// Does the ceiling sit at or above the absolute cap?
    ///
    /// Then the cap is the effective limit and the node decides on its complete
    /// cgroup charge or RSS fallback. That is the operator's
    /// choice -- they asked for a ceiling above the safety floor -- but it
    /// gives up the recovery property of this module, so the shell reports it.
    pub fn ceiling_above_cap(self) -> bool {
        match (self.high_bytes, self.rss_hard_bytes) {
            (Some(high), Some(cap)) => high >= cap,
            _ => false,
        }
    }

    /// The measurement that `metric` names. Each latch, and the walk down
    /// against it, reads this one number: two measures for one ceiling let the
    /// latch hold on what the walk down does not see.
    ///
    /// The absolute cap reads `memory.current`, which the kernel limits, but
    /// counts the file cache only up to a reserve of a sixth of the cap, 16% of
    /// the memory. The cache of a database larger than the memory fills the
    /// cgroup up to its limit and stays there, and the kernel takes it back
    /// before it kills. Counted whole, it shut every other cell out for as long
    /// as that database was open.
    ///
    /// The reserve is what the kernel needs to do that in time. A page that is
    /// written has to reach the disk first, and a kill comes when too few clean
    /// ones are left: measured with 90% of the limit in anonymous memory beside
    /// a writer, and not with 85%. A full cgroup crosses the cap here from 79%.
    ///
    /// Without growth the result is never above `memory.current`. What the use
    /// grew by since the sample before counts once more on top of it, because
    /// it may grow as much again before the next one: cells that are open
    /// already can fill the last fifth of a small container within a second.
    pub fn metric_bytes(self, mut sample: Load, metric: Metric) -> u64 {
        if self.counts_cache() {
            sample.cgroup_unreclaimable_bytes = None;
            sample.grown_bytes = 0;
        }
        if metric == Metric::InUse {
            return sample.memory_bytes();
        }
        let charge = sample.cgroup_current_bytes.unwrap_or(sample.rss_bytes);
        let without_cache = (sample.cgroup_unreclaimable_bytes)
            .zip(self.rss_hard_bytes)
            .map(|(kept, cap)| kept.saturating_add(cap / 6));
        without_cache
            .map_or(charge, |bytes| bytes.min(charge))
            .saturating_add(sample.container_reserved_bytes)
            .max(sample.used_bytes().saturating_add(sample.grown_bytes))
    }

    /// Fold a sample into the latches, and say why the node is shedding.
    ///
    /// Each ceiling latches on its own crossing: it engages at its ceiling and
    /// releases at its own low watermark, which is 80% of that ceiling. The
    /// hard cap is reported first, because it is the more serious of the two.
    ///
    /// The latches are carried separately and not derived from the reported
    /// reason. Sharing them lets one crossing hold the node against the other's
    /// watermark, in either direction: a crossing of the ordinary ceiling then
    /// holds the node on a resident-set watermark it did not cross,
    /// and a hard-cap crossing then holds it on a ceiling it never crossed.
    pub fn classify(self, s: Load, was: Latches) -> (Latches, Option<&'static str>) {
        let over = |ceiling: Option<u64>, sample: u64, latched: bool| {
            ceiling.is_some_and(|c| sample >= c || (latched && sample > Self::low_watermark(c)))
        };
        let latches = Latches {
            memory: over(
                self.high_bytes,
                self.metric_bytes(s, Metric::InUse),
                was.memory,
            ),
            rss_hard: over(
                self.rss_hard_bytes,
                self.metric_bytes(s, Metric::Rss),
                was.rss_hard,
            ),
        };
        let reason = if latches.rss_hard {
            Some(SHED_RSS_HARD)
        } else if latches.memory {
            Some(SHED_MEMORY)
        } else {
            None
        };
        (latches, reason)
    }

    /// The sample a latched ceiling releases at: 80% of the ceiling.
    ///
    /// One definition, because two callers read it. `classify` decides whether
    /// the latch still holds, and the walk down's stopping condition asks
    /// whether shedding can still get the sample down here. Two copies of the
    /// arithmetic drift, and a walk down that aims at the wrong number either
    /// stops above the line it could have reached or never stops at all.
    fn low_watermark(ceiling: u64) -> u64 {
        ceiling.saturating_mul(4) / 5
    }

    /// Whether the sample leaves the reserve below every configured low
    /// watermark. A rollout asks for more than `!pressured`: a node can be
    /// below the high watermark without enough room to absorb a donor. A
    /// disabled ceiling imposes no headroom condition.
    ///
    /// File cache is no need for memory: it fills a cgroup up to its limit as
    /// soon as the databases are larger than that, and the kernel takes it back
    /// before it kills anyone. So the headroom counts the rest only, without the
    /// reserve of the absolute cap: the low watermark leaves more than that.
    pub fn has_headroom(self, sample: Load) -> bool {
        let below = |ceiling: Option<u64>, bytes: u64| {
            ceiling.is_none_or(|ceiling| bytes <= Self::low_watermark(ceiling))
        };
        below(self.high_bytes, sample.memory_bytes())
            && below(self.rss_hard_bytes, sample.used_bytes())
    }

    /// Where the walk down against `metric` has to get the sample to.
    ///
    /// `None` means no ceiling is configured for that measurement, so nothing
    /// can latch on it and no walk down works against it.
    pub fn resume_line(self, metric: Metric) -> Option<u64> {
        let ceiling = match metric {
            Metric::InUse => self.high_bytes,
            Metric::Rss => self.rss_hard_bytes,
        };
        ceiling.map(Self::low_watermark)
    }

    /// Which measurement the walk down must work against, given the latches.
    ///
    /// The ordinary ceiling wins whenever it is latched, even if the cap is
    /// latched too. Eviction relieves the ordinary ceiling and may do nothing
    /// at all for the cap, so choosing the cap's measurement while the node is
    /// genuinely over its ordinary ceiling stops the walk down exactly when it
    /// is needed.
    pub fn walk_metric(latches: Latches) -> Metric {
        if latches.memory {
            Metric::InUse
        } else {
            Metric::Rss
        }
    }

    /// How far to shed down to. A memory trigger takes a proportion of what was
    /// just measured because the effect of an eviction is not visible until
    /// the next sample.
    pub fn release_target(resident_cells: usize) -> usize {
        resident_cells.saturating_sub((resident_cells / 10).max(1))
    }
}

pub const MAX_OUTBOUND_PIN_PERCENT: usize = 50;

/// May another cell be pinned resident by an outbound WebSocket?
///
/// An outbound socket is not hibernatable, so eviction refuses its cell for as
/// long as it is open. That is correct — a live host transport cannot survive
/// eviction — but it means every pinned cell is removed from the eviction
/// pool. Pin the whole ceiling and a resource walk down has nothing to
/// nominate. The budget is node-wide, counted in pinned *cells* rather than
/// sockets, because one socket is enough to pin. `ceiling` is the hard resident
/// cap.
pub fn may_pin_outbound(pinned_cells: usize, ceiling: Option<usize>) -> bool {
    ceiling.is_none_or(|cap| {
        // At least one, always. The share alone rounds to zero below a ceiling
        // of two, which would make an outbound socket impossible on a small
        // node rather than merely budgeted.
        pinned_cells < (cap.saturating_mul(MAX_OUTBOUND_PIN_PERCENT) / 100).max(1)
    })
}
