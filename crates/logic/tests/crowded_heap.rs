//! Placement reads how full a V8 heap is, and not only what it holds.

use celld_logic::isolate::{
    admit, place, place_cell, IsolateLoad, Placement, PoolLimits, PoolLoad,
};

fn pool(isolates: Vec<IsolateLoad>) -> PoolLoad {
    PoolLoad {
        isolates,
        limits: PoolLimits {
            grow_at: 2,
            shrink_under: 1,
            max_stateless: 2,
            max_requests: None,
            max_cells: 32,
            cells_apart: 0,
        },
        short_of_memory: false,
    }
}

fn cells(cells: usize, heap_crowded: bool) -> IsolateLoad {
    IsolateLoad {
        cells,
        heap_crowded,
        ..Default::default()
    }
}

fn requests(turns: usize, heap_crowded: bool) -> IsolateLoad {
    IsolateLoad {
        turns,
        requests: turns + 1,
        heap_crowded,
        ..Default::default()
    }
}

#[test]
fn a_cell_goes_past_a_crowded_heap() {
    assert_eq!(place_cell(&pool(vec![cells(1, true)])), Placement::Grow);
    let load = pool(vec![cells(5, true), cells(2, false)]);
    assert_eq!(place_cell(&load), Placement::Existing(1));
}

/// The script alone fills it, and it would fill the next one as much.
#[test]
fn an_empty_isolate_takes_a_cell_however_full_it_is() {
    let load = pool(vec![cells(0, true)]);
    assert_eq!(place_cell(&load), Placement::Existing(0));
}

#[test]
fn a_request_takes_a_crowded_heap_last() {
    let load = pool(vec![requests(0, true), requests(1, false)]);
    assert_eq!(place(&load), Placement::Existing(1));
    assert_eq!(place(&pool(vec![requests(0, true)])), Placement::Grow);
    let full = pool(vec![requests(3, true), requests(1, true)]);
    assert_eq!(place(&full), Placement::Existing(1));
}

/// A node short of memory builds no other heap for it.
#[test]
fn a_shedding_node_does_not_grow_past_a_crowded_heap() {
    let load = pool(vec![requests(0, true)]);
    assert_eq!(admit(&load, true), Ok(Placement::Existing(0)));
}

fn apart(isolates: Vec<IsolateLoad>, short_of_memory: bool) -> PoolLoad {
    let mut load = pool(isolates);
    load.limits.max_cells = 4;
    load.limits.cells_apart = 3;
    load.short_of_memory = short_of_memory;
    load
}

#[test]
fn cells_have_isolates_of_their_own_while_there_is_room() {
    let one = || cells(1, false);
    assert_eq!(place_cell(&apart(vec![], false)), Placement::Grow);
    assert_eq!(
        place_cell(&apart(vec![one(), one()], false)),
        Placement::Grow
    );
    // One that has become empty comes first, also when there are many.
    let load = apart(vec![one(), cells(0, false), one(), one()], false);
    assert_eq!(place_cell(&load), Placement::Existing(1));
    // Then they spread over those that are there, and past one in a long turn.
    let load = apart(
        vec![cells(2, false), cells(1, true), cells(2, false)],
        false,
    );
    assert_eq!(place_cell(&load), Placement::Existing(0));
    let load = apart(
        vec![cells(4, false), cells(3, false), cells(2, false)],
        false,
    );
    assert_eq!(place_cell(&load), Placement::Existing(2));
    let load = apart(vec![cells(4, false); 3], false);
    assert_eq!(place_cell(&load), Placement::Grow);
}

/// Their number follows the memory of the node, and not the databases.
#[test]
fn many_cells_do_not_bring_many_isolates() {
    let mut load = apart(Vec::new(), false);
    load.limits.max_cells = 32;
    load.limits.cells_apart = 10;
    for _ in 0..200 {
        match place_cell(&load) {
            Placement::Existing(id) => load.isolates[id].cells += 1,
            Placement::Grow => load.isolates.push(cells(1, false)),
        }
    }
    let cells: Vec<usize> = load.isolates.iter().map(|isolate| isolate.cells).collect();
    assert_eq!(cells, [20; 10]);
}

#[test]
fn cells_share_at_once_on_a_node_that_is_short_of_memory() {
    // In the fullest one, so that the others can become empty and give their memory back.
    let load = apart(vec![cells(1, false), cells(2, false)], true);
    assert_eq!(place_cell(&load), Placement::Existing(1));
    assert_eq!(
        place_cell(&apart(vec![cells(4, false)], true)),
        Placement::Grow
    );
}
