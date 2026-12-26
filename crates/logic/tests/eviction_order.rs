// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Whom a node over its memory gives back first, when some cells have an isolate of their
//! own, as D1 databases do.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::*;
use scripted::{config, Shell};

/// Send a sample of a node over its memory, and return the cells that leave for it.
fn sheds(shell: &mut Shell, resident_cells: usize) -> Vec<String> {
    let load = Load {
        resident_cells,
        rss_bytes: 2_000,
        in_use_bytes: 2_000,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        cgroup_unreclaimable_bytes: None,
        container_reserved_bytes: 0,
        grown_bytes: 0,
    };
    let now_mono_ms = shell.now;
    let effects = shell.send(Event::LoadSampled { load, now_mono_ms });
    let proofs = effects.iter().filter_map(|effect| match effect {
        Effect::EnsureDurable { cell, .. } => Some(cell.clone()),
        _ => None,
    });
    proofs.collect()
}

/// Cells by their isolates, idle for a minute, on a node that sheds one at a time.
fn idle(cells: &[(&str, u64)]) -> Shell {
    let mut shell = Shell::new(Config {
        ownership_on_evict: OwnershipOnEvict::Sticky,
        pressure: PressureConfig {
            high_bytes: Some(1_000),
            rss_hard_bytes: None,
            limit_bytes: None,
        },
        ..config()
    });
    for (cell, heap) in cells {
        shell.heap = Some(isolate::HeapId::new(*heap));
        let request = shell.request(cell);
        shell.finish(request);
    }
    shell.tick(60_000);
    shell
}

fn used(shell: &mut Shell, cell: &str) {
    let request = shell.request(cell);
    shell.finish(request);
}

const CELLS: [(&str, u64); 5] = [
    ("busy database", 1),
    ("idle database", 2),
    ("object 1", 3),
    ("object 2", 3),
    ("object 3", 3),
];

/// Its isolate is the emptiest, and an idle object has two neighbours.
#[test]
fn a_database_in_use_stays_while_there_are_idle_cells() {
    let mut shell = idle(&CELLS);
    let mut left = Vec::new();
    for resident in (2..=5).rev() {
        used(&mut shell, "busy database");
        let victims = sheds(&mut shell, resident);
        assert_eq!(victims.len(), 1, "{left:?} have left");
        shell.finish_eviction(&victims[0]);
        left.extend(victims);
        shell.tick(500);
    }
    // The one with an isolate of its own gives the most memory back. Then the objects go,
    // because their isolate is worth nothing before it is empty.
    let expected = ["idle database", "object 1", "object 2", "object 3"];
    assert_eq!(left, expected);
}

/// When nothing is idle, the emptiest isolate goes first as before.
#[test]
fn of_cells_in_use_the_one_alone_goes_first() {
    let mut shell = idle(&CELLS);
    for (cell, _) in CELLS {
        used(&mut shell, cell);
    }
    assert_eq!(sheds(&mut shell, 5), ["busy database"]);
}

/// Some seconds after its last request a database is as idle as the others.
#[test]
fn a_database_is_in_use_for_ten_seconds() {
    let mut shell = idle(&CELLS[2..]);
    shell.heap = Some(isolate::HeapId::new(1));
    used(&mut shell, "database");
    shell.tick(9_999);
    assert_eq!(sheds(&mut shell, 4), ["object 1"]);
    let mut shell = idle(&CELLS[2..]);
    shell.heap = Some(isolate::HeapId::new(1));
    used(&mut shell, "database");
    shell.tick(10_000);
    assert_eq!(sheds(&mut shell, 4), ["database"]);
}

/// The proof of the only idle cell fails each time. The node has to give memory back, and
/// takes the one in use then.
#[test]
fn a_cell_that_cannot_leave_does_not_keep_the_others() {
    let mut shell = idle(&[("stuck", 1), ("busy", 2)]);
    let mut tried = Vec::new();
    for _ in 0..4 {
        used(&mut shell, "busy");
        for victim in sheds(&mut shell, 2) {
            let op = shell.expect("a proof", |effect| match effect {
                Effect::EnsureDurable { op, cell, .. } if *cell == victim => Some(*op),
                _ => None,
            });
            tried.push(victim);
            let result = Err(Failure::Definite);
            shell.send(Event::DurabilityChecked { op, result });
        }
        shell.tick(1_000);
    }
    assert_eq!(tried, ["stuck", "busy", "stuck", "busy"]);
}

/// Many cells come within one sample, and what the node expects of them does not fit. They
/// wait for the next sample, and nobody leaves for them.
#[test]
fn a_burst_of_new_cells_evicts_nobody() {
    let mib = |bytes: u64| bytes << 20;
    let mut shell = Shell::new(Config {
        max_resident: 1_000,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        pressure: PressureConfig {
            high_bytes: Some(mib(204)),
            rss_hard_bytes: None,
            limit_bytes: Some(mib(256)),
        },
        ..config()
    });
    let sample = |shell: &mut Shell, used: u64| {
        let load = Load {
            resident_cells: 1,
            rss_bytes: mib(used),
            in_use_bytes: mib(used),
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: None,
            cgroup_unreclaimable_bytes: None,
            container_reserved_bytes: 0,
            grown_bytes: 0,
        };
        let now_mono_ms = shell.now;
        shell.send(Event::LoadSampled { load, now_mono_ms });
        shell.settle();
    };
    let evictions = |shell: &mut Shell| {
        let mut count = 0;
        while (shell.take(|effect| match effect {
            Effect::EnsureDurable { op, .. } => Some(*op),
            _ => None,
        }))
        .is_some()
        {
            count += 1;
        }
        count
    };
    sample(&mut shell, 120);
    let resident = |shell: &Shell| {
        let cells = (0..60).map(|n| shell.state.phase(&format!("c{n}")));
        cells
            .filter(|phase| matches!(phase, Some(Phase::Resident { .. })))
            .count()
    };
    for n in 0..60 {
        let request = shell.request(&format!("c{n}"));
        shell.finish(request);
    }
    let first = resident(&shell);
    assert!(
        (10..60).contains(&first),
        "{first} fit into the first sample"
    );
    assert!(!shell.state.has_memory_for_a_cell() && !shell.state.shedding());
    assert_eq!(evictions(&mut shell), 0);
    for _ in 0..5 {
        shell.tick(1_000);
        sample(&mut shell, 120);
    }
    assert_eq!((resident(&shell), evictions(&mut shell)), (60, 0));
    // Without the room itself one leaves for the next, as before.
    shell.tick(1_000);
    sample(&mut shell, 203);
    shell.request("late");
    assert_eq!(evictions(&mut shell), 1);
}

/// Finished cells gather, as the runs of a Workflow do, and new ones go on to come. Those
/// that nobody uses leave one by one before the node has to walk down.
#[test]
fn a_node_that_fills_with_idle_cells_never_walks_down() {
    let mib = |bytes: u64| bytes << 20;
    let mut shell = Shell::new(Config {
        max_resident: 10_000,
        max_evictions: 4,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        pressure: PressureConfig::from_limits(Some(mib(256)), None),
        ..config()
    });
    // A node of 40 MiB, of which each cell takes a third of one.
    let resident = |shell: &Shell| shell.state.occupied();
    let (mut peak, mut evicted) = (0, 0);
    for second in 0..220_u64 {
        for n in 0..3 {
            let request = shell.request(&format!("run-{second}-{n}"));
            shell.finish(request);
        }
        // One that is asked all the time stays.
        let busy = shell.request("busy");
        shell.finish(busy);
        while let Some(op) = shell.take(|effect| match effect {
            Effect::EnsureDurable { op, .. } => Some(*op),
            _ => None,
        }) {
            shell.send(Event::DurabilityChecked { op, result: Ok(()) });
            let (op, cell) = shell.expect("a stop", |effect| match effect {
                Effect::StopRuntime { op, cell, .. } => Some((*op, cell.clone())),
                _ => None,
            });
            assert_ne!(cell, "busy");
            shell.send(Event::RuntimeStopped { op });
            shell.settle();
            evicted += 1;
            if evicted % 12 == 0 {
                break;
            }
        }
        shell.tick(1_000);
        let used = mib(40) + resident(&shell) as u64 * mib(1) / 3;
        let load = Load {
            resident_cells: resident(&shell),
            rss_bytes: used,
            in_use_bytes: used,
            cgroup_working_set_bytes: None,
            // The file cache fills the container.
            cgroup_current_bytes: Some(mib(256)),
            cgroup_unreclaimable_bytes: Some(used),
            container_reserved_bytes: 0,
            grown_bytes: 0,
        };
        let now_mono_ms = shell.now;
        shell.send(Event::LoadSampled { load, now_mono_ms });
        assert!(
            !shell.state.shedding(),
            "second {second}: {} MiB",
            used >> 20
        );
        shell.settle();
        peak = peak.max(used >> 20);
    }
    assert!((170..203).contains(&peak), "{peak} MiB");
    assert!(evicted > 100, "{evicted}");
}

/// The node stands near the line with cells that rest longer than the 10 seconds between
/// two requests. They all fit, so none of them leaves, however long that lasts.
#[test]
fn a_node_that_stands_near_the_line_keeps_its_cells() {
    let mib = |bytes: u64| bytes << 20;
    let mut shell = Shell::new(Config {
        max_resident: 10_000,
        max_evictions: 4,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        pressure: PressureConfig::from_limits(Some(mib(256)), None),
        ..config()
    });
    let sample = |shell: &mut Shell| {
        let used = mib(195);
        let load = Load {
            resident_cells: shell.state.occupied(),
            rss_bytes: used,
            in_use_bytes: used,
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: Some(used),
            cgroup_unreclaimable_bytes: Some(used),
            container_reserved_bytes: 0,
            grown_bytes: 0,
        };
        assert!(shell.state.pressure().nears_a_line(load));
        let now_mono_ms = shell.now;
        shell.send(Event::LoadSampled { load, now_mono_ms });
        assert!(!shell.state.shedding());
        shell.settle();
    };
    let evictions = |shell: &mut Shell| {
        let proofs = |effect: &Effect| matches!(effect, Effect::EnsureDurable { .. }).then_some(());
        std::iter::from_fn(|| shell.take(proofs)).count()
    };
    for n in 0..150 {
        used(&mut shell, &format!("c{n}"));
    }
    for second in 0..300 {
        shell.tick(1_000);
        for n in (0..150).filter(|n| n % 60 == second % 60) {
            used(&mut shell, &format!("c{n}"));
        }
        sample(&mut shell);
        assert_eq!(evictions(&mut shell), 0, "second {second}");
    }
    // A new one lets two go that nobody uses, and no more.
    used(&mut shell, "new");
    for _ in 0..3 {
        shell.tick(1_000);
        sample(&mut shell);
    }
    assert_eq!(evictions(&mut shell), 2);
}
