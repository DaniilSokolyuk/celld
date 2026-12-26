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
