// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A large write is packed beside the rounds of the log.
//!
//! A round packs all cells that wait for a proof, and is over when the slowest is. So a
//! large transaction of one cell made the small writes of all others wait, until their time
//! for a proof was over. Now the loop packs such a cell beside the round. The cell is in no
//! round meanwhile, and in the next one it only sends what is packed.
//!
//! Litestream has no such round: each of its databases has a monitor of its own.

use super::*;

/// What makes a write large, in pages that its connection wrote since the last capture.
/// 4 MiB, the size from which an upload goes from the disk.
pub(super) const LARGE_PAGES: u32 = 1024;

/// How many cells are packed beside the rounds at once. A round alone packed up to eight.
pub(super) const PLACES: usize = 3;

/// From 64 MiB on a write leaves the last place free. Such a packing can take longer than a
/// smaller write may wait for its proof.
const HUGE_PAGES: u32 = 16 * LARGE_PAGES;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum State {
    #[default]
    Idle,
    Runs,
    /// All that these tickets ask for is packed. The next round sends it and packs nothing,
    /// so what was written meanwhile, large or not, waits for its own turn. That gives each
    /// ticket its proof in bounded time, also when the cell never stops writing.
    Packed(u64),
    /// The next round packs it again, and its waiters learn the error there.
    Failed,
}

/// The packing of one cell.
#[derive(Debug, Default)]
pub(super) struct Packing(Mutex<State>);

/// What a round does with a cell.
pub(super) enum Way {
    /// Take it, with the tickets that are packed already, if there are any.
    Round(Option<u64>),
    Beside(tokio::sync::OwnedSemaphorePermit),
    /// It is packed now, or there is no place for it. The end of a packing wakes the loop.
    Wait,
}

impl Packing {
    pub(super) fn way(&self, new_pages: u32, places: &Arc<Semaphore>) -> Way {
        let mut state = self.0.lock().unwrap();
        match *state {
            State::Runs => Way::Wait,
            State::Packed(tickets) => {
                *state = State::Idle;
                Way::Round(Some(tickets))
            }
            State::Failed => {
                *state = State::Idle;
                Way::Round(None)
            }
            State::Idle if new_pages < LARGE_PAGES => Way::Round(None),
            // Only the loop of the log takes places, so none goes between the two looks.
            State::Idle if new_pages >= HUGE_PAGES && places.available_permits() < 2 => Way::Wait,
            State::Idle => match places.clone().try_acquire_owned() {
                Ok(place) => {
                    *state = State::Runs;
                    Way::Beside(place)
                }
                Err(_) => Way::Wait,
            },
        }
    }

    /// Keep the cell out of the rounds for a packing that its caller waits for, unless one
    /// runs already.
    fn claim(&self) -> bool {
        let mut state = self.0.lock().unwrap();
        let free = *state != State::Runs;
        if free {
            *state = State::Runs;
        }
        free
    }
}

/// A packing that runs. Its end is told also when the packing panics or never began.
struct Running {
    handle: CellHandle,
    end: State,
    place: Option<tokio::sync::OwnedSemaphorePermit>,
    dirty_ship: Arc<Notify>,
}

impl Drop for Running {
    fn drop(&mut self) {
        *self.handle.packing.0.lock().unwrap() = self.end;
        // The loop looks for a place as soon as it wakes.
        drop(self.place.take());
        self.dirty_ship.notify_one();
    }
}

pub(super) fn pack_beside(
    handle: CellHandle,
    place: tokio::sync::OwnedSemaphorePermit,
    dirty_ship: Arc<Notify>,
) {
    let running = Running {
        handle,
        end: State::Failed,
        place: Some(place),
        dirty_ship,
    };
    asyncrt::blocking(move || {
        let mut running = running;
        // Tickets taken before the capture are covered by it, as in a round.
        let tickets = running.handle.req_seq.load(Ordering::SeqCst);
        note_capture(&running.handle, tickets);
        match pack(&running.handle) {
            Ok(()) => {
                note_packed(&running.handle, tickets);
                running.end = State::Packed(tickets);
            }
            Err(error) => warn!(%error, "a large write could not be packed beside the round"),
        }
    })
    .detach();
}

/// Pack for a caller that asks for the proof afterwards, as an import does.
pub(super) fn pack_for_a_caller(
    handle: CellHandle,
    dirty_ship: Arc<Notify>,
) -> celld_ltx::Result<()> {
    let _running = handle.packing.claim().then(|| Running {
        handle: handle.clone(),
        end: State::Idle,
        place: None,
        dirty_ship,
    });
    pack(&handle)
}

fn pack(handle: &CellHandle) -> celld_ltx::Result<()> {
    let mut replica = handle.replica.lock().unwrap();
    // A cell that is closed has nothing left to pack.
    let Some(db) = managed_db_mut(&mut replica) else {
        return Ok(());
    };
    handle.capture(db)?;
    let took = db.last_sync_timing();
    info!(
        event = "cell_packed",
        read_ms = took.wal_read_us / 1000,
        encode_ms = took.ltx_encode_us / 1000,
        write_ms = took.file_write_us / 1000,
        fsync_ms = took.fsync_us / 1000,
        checkpoint_ms = took.checkpoint_us / 1000,
        "a cell was packed beside the rounds of the log"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_large_cell_takes_turns_with_its_rounds() {
        let places = Arc::new(Semaphore::new(1));
        let (cell, other) = (Packing::default(), Packing::default());
        assert!(matches!(
            cell.way(LARGE_PAGES - 1, &places),
            Way::Round(None)
        ));
        let Way::Beside(place) = cell.way(LARGE_PAGES, &places) else {
            panic!("a large write goes beside the round");
        };
        // A second request of the cell, and another large cell, wait for its end.
        assert!(matches!(cell.way(0, &places), Way::Wait));
        assert!(matches!(other.way(LARGE_PAGES, &places), Way::Wait));
        assert!(!cell.claim());
        *cell.0.lock().unwrap() = State::Packed(7);
        drop(place);
        // More was written meanwhile. What is packed goes first.
        assert!(matches!(
            cell.way(LARGE_PAGES, &places),
            Way::Round(Some(7))
        ));
        assert!(matches!(cell.way(LARGE_PAGES, &places), Way::Beside(_)));
        *cell.0.lock().unwrap() = State::Failed;
        assert!(matches!(cell.way(LARGE_PAGES, &places), Way::Round(None)));
    }

    #[test]
    fn the_last_place_is_not_for_a_huge_write() {
        let places = Arc::new(Semaphore::new(PLACES));
        let cells: [Packing; PLACES + 1] = Default::default();
        let huge = |cell: &Packing| cell.way(HUGE_PAGES, &places);
        let Way::Beside(first) = huge(&cells[0]) else {
            panic!("there are three places");
        };
        let Way::Beside(_second) = huge(&cells[1]) else {
            panic!("there are two places");
        };
        assert!(matches!(huge(&cells[2]), Way::Wait));
        let Way::Beside(_last) = cells[3].way(HUGE_PAGES - 1, &places) else {
            panic!("a smaller one takes the last place");
        };
        drop(first);
        assert!(matches!(huge(&cells[2]), Way::Wait));
    }
}
