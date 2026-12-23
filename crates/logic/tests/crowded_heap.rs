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
        },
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
