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

/// The walk down goes on until a fifth is free. A cell that came at its beginning gets in
/// as soon as it has room below the line, and as many as fit there, but not above it.
#[test]
fn a_walk_down_lets_a_cell_in_that_has_room() {
    let mib = |bytes: u64| bytes << 20;
    let mut shell = Shell::new(Config {
        max_resident: 1_000,
        max_evictions: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        // It begins at 204 MiB and ends at 163.
        pressure: PressureConfig::from_limits(Some(mib(256)), None),
        ..config()
    });
    let sample = |shell: &mut Shell, used: u64| {
        shell.tick(1_000);
        let load = Load {
            resident_cells: shell.state.occupied(),
            rss_bytes: mib(used),
            in_use_bytes: mib(used),
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: Some(mib(used)),
            cgroup_unreclaimable_bytes: Some(mib(used)),
            container_reserved_bytes: 0,
            grown_bytes: 0,
        };
        let now_mono_ms = shell.now;
        shell.send(Event::LoadSampled { load, now_mono_ms });
        shell.settle();
    };
    for n in 0..100 {
        used(&mut shell, &format!("c{n}"));
    }
    sample(&mut shell, 206);
    assert!(shell.state.shedding());
    for n in 0..10 {
        shell.request(&format!("new-{n}"));
    }
    let came = |shell: &Shell| {
        let new = (0..10).map(|n| shell.state.phase(&format!("new-{n}")));
        new.filter(|phase| matches!(phase, Some(Phase::Resident { .. })))
            .count()
    };
    sample(&mut shell, 202);
    assert_eq!(came(&shell), 0, "no room yet");
    // Four megabytes for each, below 204.8.
    sample(&mut shell, 195);
    assert_eq!(came(&shell), 2);
    sample(&mut shell, 194);
    assert_eq!(came(&shell), 4);
    assert!(shell.state.shedding(), "the walk goes on");
    sample(&mut shell, 160);
    assert_eq!(came(&shell), 10);
    assert!(!shell.state.shedding());
}

/// Each cell takes 40 MiB. One that came in below the line would bring the node back over
/// it, and so would the next: the walk ends first, and then it comes in.
#[test]
fn a_walk_down_of_large_cells_lets_none_in_before_its_end() {
    let mib = |bytes: u64| bytes << 20;
    let mut shell = Shell::new(Config {
        max_resident: 1_000,
        max_evictions: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        pressure: PressureConfig::from_limits(Some(mib(256)), None),
        ..config()
    });
    for n in 0..5 {
        used(&mut shell, &format!("c{n}"));
    }
    let sample = |shell: &mut Shell, cells: usize, used: u64| {
        shell.tick(1_000);
        let load = Load {
            resident_cells: cells,
            rss_bytes: mib(used),
            in_use_bytes: mib(used),
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: Some(mib(used)),
            cgroup_unreclaimable_bytes: Some(mib(used)),
            container_reserved_bytes: 0,
            grown_bytes: 0,
        };
        let now_mono_ms = shell.now;
        shell.send(Event::LoadSampled { load, now_mono_ms });
        shell.settle();
    };
    sample(&mut shell, 5, 206);
    shell.request("new");
    sample(&mut shell, 4, 170);
    assert!(shell.state.shedding());
    assert_eq!(shell.state.phase("new"), Some(&Phase::WaitingCapacity));
    sample(&mut shell, 3, 130);
    assert!(!shell.state.shedding());
    assert!(matches!(
        shell.state.phase("new"),
        Some(Phase::Resident { .. })
    ));
}
