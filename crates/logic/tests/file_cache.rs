// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The file cache of a database larger than the memory fills a cgroup up to
//! its limit. It must not make the node shed or refuse other cells, and the
//! node must still shed before the kernel has nothing left to take back.

use celld_logic::pressure::{Latches, Load, Metric, PressureConfig, SHED_MEMORY, SHED_RSS_HARD};

/// In a cgroup of 100,000 units: anonymous memory, of which `slack` is with the
/// allocator, and file cache up to `current`.
fn load(anon: u64, slack: u64, current: u64) -> Load {
    let cache = current - anon;
    Load {
        resident_cells: 10,
        rss_bytes: anon,
        in_use_bytes: anon - slack,
        // A database that is read twice is mostly active file cache.
        cgroup_working_set_bytes: Some(anon + cache / 4 * 3),
        cgroup_current_bytes: Some(current),
        cgroup_unreclaimable_bytes: Some(anon),
        container_reserved_bytes: 0,
        grown_bytes: 0,
    }
}

fn config() -> PressureConfig {
    PressureConfig::from_limits(Some(100_000), None)
}

fn reason(load: Load, was: Latches) -> Option<&'static str> {
    config().classify(load, was).1
}

#[test]
fn file_cache_does_not_shed() {
    let none = Latches::default();
    let held = Latches {
        memory: true,
        rss_hard: true,
    };
    for anon in [10_000, 30_000, 60_000] {
        assert_eq!(reason(load(anon, 0, 100_000), none), None, "{anon}");
        // A node that shed for its own memory goes on once that is gone.
        assert_eq!(reason(load(anon, 0, 100_000), held), None, "{anon}");
    }
}

#[test]
fn a_node_sheds_while_the_kernel_can_still_take_cache_back() {
    let none = Latches::default();
    assert_eq!(reason(load(78_000, 0, 100_000), none), None);
    assert_eq!(reason(load(80_000, 0, 100_000), none), Some(SHED_RSS_HARD));
    // The allocator returns its slack later than the kernel needs it.
    assert_eq!(
        reason(load(80_000, 40_000, 100_000), none),
        Some(SHED_RSS_HARD)
    );
    // With room below the limit the slack is no reason.
    assert_eq!(reason(load(80_000, 40_000, 90_000), none), None);
    assert_eq!(reason(load(80_000, 0, 90_000), none), Some(SHED_MEMORY));
    // It holds until the memory is well below the ceiling.
    let latched = config().classify(load(80_000, 40_000, 100_000), none).0;
    assert_eq!(
        reason(load(65_000, 30_000, 100_000), latched),
        Some(SHED_RSS_HARD)
    );
    assert_eq!(reason(load(59_000, 30_000, 100_000), latched), None);
}

#[test]
fn the_cap_never_reads_more_than_the_charge() {
    for current in (10_000..=100_000).step_by(5_000) {
        for anon in (5_000..=current).step_by(5_000) {
            let load = load(anon, 0, current);
            let bytes = config().metric_bytes(load, Metric::Rss);
            assert!((anon..=current).contains(&bytes), "{load:?}: {bytes}");
        }
    }
    // Nothing says what is cache, or the containers are outside the cgroup.
    let unknown = Load {
        cgroup_unreclaimable_bytes: None,
        ..load(10_000, 0, 96_000)
    };
    assert_eq!(config().metric_bytes(unknown, Metric::Rss), 96_000);
    let containers = Load {
        container_reserved_bytes: 75_000,
        ..load(10_000, 0, 100_000)
    };
    assert_eq!(reason(containers, Latches::default()), Some(SHED_RSS_HARD));
}

const MIB: u64 = 1 << 20;

/// A small container whose database fills the rest of it with clean cache.
fn pod(total: u64, used: u64) -> (PressureConfig, Load) {
    let config = PressureConfig::from_limits(Some(total * MIB), None);
    (config, load(used * MIB, 0, total * MIB))
}

#[test]
fn a_cell_opens_beside_a_database_larger_than_the_memory() {
    for (total, rest, full) in [(256, 110, 208), (512, 110, 464), (1024, 130, 976)] {
        let (config, sample) = pod(total, rest);
        assert!(config.admits(sample, 0), "{total}");
        assert!(!config.closes(sample, false), "{total}");
        // The reserve for the cells that are open already stays free.
        assert!(config.admits(pod(total, full - 1).1, 0), "{total}");
        assert!(!config.admits(pod(total, full).1, 0), "{total}");
    }
    // Without a limit, or with pressure off, only the latches count.
    assert!(PressureConfig::from_limits(None, None).admits(pod(256, 255).1, 9));
    assert!(PressureConfig::from_limits(Some(256 * MIB), Some(0)).admits(pod(256, 255).1, 9));
}

#[test]
fn a_burst_counts_once_more_before_the_next_sample() {
    let (config, before) = pod(256, 120);
    let grown = pod(256, 190).1.since(Some(before));
    assert_eq!(grown.grown_bytes, 70 * MIB);
    assert!(!config.admits(grown, 0));
    let (latches, reason) = config.classify(grown, Latches::default());
    assert_eq!(reason, Some(SHED_RSS_HARD));
    // It stood still, so there is room again.
    let calm = pod(256, 190).1.since(Some(grown));
    assert!(config.admits(calm, 0));
    // The first sample has nothing to grow from.
    assert_eq!(pod(256, 190).1.since(None).grown_bytes, 0);
    // The latch holds down to its own line, like after every crossing.
    assert_eq!(config.classify(calm, latches).1, Some(SHED_RSS_HARD));
    assert_eq!(config.classify(pod(256, 150).1, latches).1, None);
}

#[test]
fn the_sampler_acts_on_a_sample_only_when_it_closes_the_node() {
    let (config, calm) = pod(256, 110);
    assert!(!config.closes(calm, false));
    assert!(config.closes(pod(256, 208).1, false));
    // A node that sheds already goes on until its lower line.
    let between = pod(256, 170).1;
    assert!(!config.closes(between, false));
    assert!(config.closes(between, true));
}

#[test]
fn a_burst_between_two_samples_is_seen_once() {
    let (config, before) = pod(256, 110);
    assert!(!config.ran_out(before, pod(256, 150).1));
    // 185 used and 75 more to come do not fit.
    assert!(config.ran_out(before, pod(256, 185).1));
    // The core knows already that there is no room.
    assert!(!config.ran_out(pod(256, 210).1, pod(256, 230).1));
}

/// Idle cells begin to leave before each line at which a node walks down, on any size, with
/// a file cache that fills the container and without one.
#[test]
fn a_node_is_near_a_line_before_it_walks_down() {
    for total in [128_u64, 256, 512, 1024, 8192] {
        for full in [false, true] {
            let config = PressureConfig::from_limits(Some(total * MIB), None);
            let (mut near, mut down) = (None, None);
            for used in 1..=total {
                let mut sample = load(used * MIB, 0, total * MIB);
                sample.cgroup_unreclaimable_bytes = Some(used * MIB);
                sample.cgroup_current_bytes = Some(if full { total } else { used } * MIB);
                if near.is_none() && config.nears_a_line(sample) {
                    near = Some(used);
                }
                if down.is_none() && config.classify(sample, Default::default()).1.is_some() {
                    down = Some(used);
                }
            }
            let (near, down) = (near.unwrap(), down.unwrap());
            let room = down - near;
            assert!(
                room.abs_diff(total / 16) <= 1,
                "{total} {full}: {near} {down}"
            );
        }
    }
}
