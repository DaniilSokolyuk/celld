// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A bundle leaves a cell behind that takes long.
//!
//! A bundle captures its cells one after the other. While one of them takes long, the rows
//! of all others are on the nodes alone, and the rounds of the log go on confirming more of
//! them. Nobody can tell beforehand that a cell will take long. SQLite tells the pages of a
//! transaction only once the WAL has it. A small write can need an image of the whole
//! database. A checkpoint waits for a transaction that is open.
//!
//! So the bundle waits for each cell for a short time. Then it leaves the worker that has
//! the cell behind, and goes on with the next cell in a new one. The worker ends its capture
//! and credits nothing. What it packed is on the disk, and the next round sends it.
//!
//! Whoever closes a cell, for an eviction, a handoff, a restore or the end of the node, takes
//! the database under the lock of its replica. The worker has that lock for as long as it
//! uses the database. So they wait for its end, as they do for a packing beside the rounds,
//! and a worker that gets the lock after them finds no database.

use std::collections::{BTreeMap, VecDeque};

use super::*;

/// How many workers a node leaves behind at once. Each has a thread and what a capture needs
/// of the memory. When there are so many, a bundle waits for its cell.
pub(super) const LEFT_BEHIND: usize = 4;

/// How long a bundle waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Patience {
    /// For one cell (`CELLD_LOG_BUNDLE_CELL_MS`), 0 for as long as it takes.
    pub(crate) cell_ms: u64,
    /// For all its cells together (`CELLD_LOG_BUNDLE_MAX_MS`), 0 for as long as it takes.
    pub(crate) all_ms: u64,
}

type Key = (String, u64);

/// The cells of one bundle, which one worker after the other captures.
struct Walk {
    state: Mutex<State>,
    max_bytes: usize,
    direct: Arc<Direct>,
    rounds_run: bool,
    dirty_ship: Arc<Notify>,
}

struct State {
    /// The worker whose rows count. The ones before it were left behind.
    turn: u64,
    cells: VecDeque<(Key, CellHandle)>,
    /// The cell that this worker has, and since when.
    now: Option<(Key, CellHandle, u64)>,
    /// The last cell that a worker has begun.
    last: Option<Key>,
    held: usize,
    capture: BundleCapture,
    left_behind: BTreeMap<u64, tokio::sync::OwnedSemaphorePermit>,
}

/// One cell in the hands of a worker. Its end is told also when the capture panics.
struct Turn<'a> {
    walk: &'a Walk,
    turn: u64,
    handle: CellHandle,
    /// The tickets that the capture covers, once it has ended well.
    packed: Option<u64>,
}

impl Turn<'_> {
    fn is_left_behind(&self) -> bool {
        self.walk.state.lock().unwrap().turn != self.turn
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut state = self.walk.state.lock().unwrap();
        let Some(place) = state.left_behind.remove(&self.turn) else {
            return;
        };
        self.handle.packing.comes_back(self.packed);
        drop(place);
        self.walk.dirty_ship.notify_one();
    }
}

impl Walk {
    fn work(&self, turn: u64) {
        loop {
            let ((cell, epoch), handle) = {
                let mut state = self.state.lock().unwrap();
                if state.turn != turn || state.capture.full.is_some() {
                    return;
                }
                let Some((key, handle)) = state.cells.pop_front() else {
                    return;
                };
                state.now = Some((key.clone(), handle.clone(), asyncrt::mono_ms()));
                state.last = Some(key.clone());
                (key, handle)
            };
            let mut mine = Turn {
                walk: self,
                turn,
                handle: handle.clone(),
                packed: None,
            };
            let max_bytes = self.max_bytes - self.state.lock().unwrap().held;
            let captured = self.capture(&mut mine, &cell, epoch, max_bytes);
            let mut state = self.state.lock().unwrap();
            if state.turn != turn {
                return;
            }
            state.now = None;
            let Some(captured) = captured else {
                continue;
            };
            handle.packing.went_up();
            state.held += captured.bytes;
            state.capture.entries.extend(captured.entries);
            if captured.full {
                state.capture.full = Some((cell, epoch));
            }
            if let Some((tickets, through)) = captured.credit {
                state.capture.credits.push((handle, tickets, through));
            }
        }
    }

    /// Capture this cell and read the rows that the bucket does not have, up to the one that
    /// brings them to `max_bytes`.
    fn capture(
        &self,
        turn: &mut Turn,
        cell: &str,
        epoch: u64,
        max_bytes: usize,
    ) -> Option<Captured> {
        let handle = turn.handle.clone();
        let tickets = handle.req_seq.load(Ordering::SeqCst);
        let began_ms = asyncrt::mono_ms();
        if (handle.packing).is_left_to_the_rounds(handle.commits.new_pages(), self.rounds_run) {
            handle.packing.pass_over();
            return None;
        }
        let mut replica = match handle.replica.try_lock() {
            Err(std::sync::TryLockError::WouldBlock) => {
                handle.packing.pass_over();
                return None;
            }
            replica => replica.unwrap(),
        };
        let db = managed_db_mut(&mut replica)?;
        #[cfg(test)]
        if let Some(held) = handle.packing.held.lock().unwrap().take() {
            let _ = held.recv();
        }
        #[cfg(debug_assertions)]
        db.hold_a_bundle_until_a_large_commit();
        let synced = handle.capture(db);
        let pos = synced.and_then(|_| db.pos());
        let Ok(pos) = pos else {
            note_capture_at(&handle, tickets, began_ms);
            return None;
        };
        turn.packed = Some(tickets);
        let mut captured = Captured::default();
        let from = handle.durable_txid.load(Ordering::SeqCst) + 1;
        let mut complete = true;
        let mut through = pos.txid.0;
        for txid in from..=pos.txid.0 {
            if turn.is_left_behind() {
                // Nobody waits for these rows any more, and they would stay in memory.
                note_packed(&handle, tickets);
                return None;
            }
            match handle.read_row(db, txid, &self.direct) {
                Ok(None) => {
                    through = txid - 1;
                    complete = txid > from;
                    break;
                }
                Ok(Some(bytes)) => {
                    captured.bytes += bytes.len();
                    captured.entries.push(celld_ltx::bundle::BundleEntry {
                        cell: cell.to_owned(),
                        cell_epoch: epoch,
                        txid,
                        bytes,
                    });
                    if captured.bytes >= max_bytes {
                        captured.full = true;
                        through = txid;
                        break;
                    }
                }
                Err(error) => {
                    warn!(%error, txid, "read staged l0 for bundle failed");
                    complete = false;
                    break;
                }
            }
        }
        drop(replica);
        let tickets = (through == pos.txid.0).then_some(tickets);
        // The budget of a proof runs from the capture that covers
        // its ticket. The newest rows of a long backlog are not in
        // this bundle, and their cell waits for its turn.
        if let Some(tickets) = tickets {
            note_capture_at(&handle, tickets, began_ms);
            note_packed(&handle, tickets);
        }
        captured.credit = complete.then_some((tickets, through));
        Some(captured)
    }
}

/// What a worker has of one cell.
#[derive(Default)]
struct Captured {
    entries: Vec<celld_ltx::bundle::BundleEntry>,
    bytes: usize,
    full: bool,
    credit: Option<(Option<u64>, u64)>,
}

/// The bundles of a node.
pub(super) struct Bundling {
    patience: Patience,
    direct: Arc<Direct>,
    dirty_ship: Arc<Notify>,
    places: Arc<Semaphore>,
    waited_for_a_place: AtomicBool,
}

/// What the bundle does about the cell that its worker has.
enum Look {
    /// Look again after so many milliseconds.
    Wait(u64),
    LeftBehind,
}

impl Bundling {
    pub(super) fn new(patience: Patience, direct: Arc<Direct>, dirty_ship: Arc<Notify>) -> Self {
        Self {
            patience,
            direct,
            dirty_ship,
            places: Arc::new(Semaphore::new(LEFT_BEHIND)),
            waited_for_a_place: AtomicBool::new(false),
        }
    }

    /// Capture these cells for one bundle.
    ///
    /// A row for the bucket alone ends the rows of its cell. The upload of the cell takes it.
    pub(super) async fn capture(
        &self,
        cells: Vec<(Key, CellHandle)>,
        max_bytes: usize,
        rounds_run: bool,
    ) -> BundleCapture {
        let walk = Arc::new(Walk {
            state: Mutex::new(State {
                turn: 0,
                cells: cells.into(),
                now: None,
                last: None,
                held: 0,
                capture: BundleCapture::default(),
                left_behind: BTreeMap::new(),
            }),
            max_bytes,
            direct: self.direct.clone(),
            rounds_run,
            dirty_ship: self.dirty_ship.clone(),
        });
        let began_ms = asyncrt::mono_ms();
        let mut turn = 0;
        loop {
            let worker = walk.clone();
            let mut worker = asyncrt::blocking(move || worker.work(turn));
            let mut wait_ms = self.first_look_ms();
            let left_behind = loop {
                asyncrt::select_biased! {
                    "a worker that has ended wins a tie, so its cells are in the bundle";
                    _ = &mut worker => break false,
                    _ = asyncrt::sleep(Duration::from_millis(wait_ms)) => {},
                }
                match self.look(&walk, began_ms) {
                    Look::Wait(ms) => wait_ms = ms,
                    Look::LeftBehind => break true,
                }
            };
            let state = walk.state.lock().unwrap();
            if !left_behind || state.cells.is_empty() {
                break;
            }
            turn = state.turn;
        }
        let mut state = walk.state.lock().unwrap();
        // A worker that panicked had a cell, and it can still have one that was left behind.
        state.turn += 1;
        std::mem::take(&mut state.capture)
    }

    fn first_look_ms(&self) -> u64 {
        let Patience { cell_ms, all_ms } = self.patience;
        [cell_ms, all_ms]
            .into_iter()
            .filter(|ms| *ms > 0)
            .min()
            .unwrap_or(60_000)
    }

    fn look(&self, walk: &Walk, began_ms: u64) -> Look {
        let Patience { cell_ms, all_ms } = self.patience;
        let now_ms = asyncrt::mono_ms();
        let mut state = walk.state.lock().unwrap();
        let took_ms = now_ms.saturating_sub(began_ms);
        if all_ms > 0 && took_ms >= all_ms && !state.cells.is_empty() && state.last.is_some() {
            state.capture.cut = state.last.clone();
            state.cells.clear();
        }
        let until_all = match state.cells.is_empty() || all_ms == 0 {
            true => u64::MAX,
            false => all_ms.saturating_sub(took_ms).max(1),
        };
        let Some((key, handle, since_ms)) = state.now.clone().filter(|_| cell_ms > 0) else {
            return Look::Wait(self.first_look_ms().min(until_all));
        };
        let waited_ms = now_ms.saturating_sub(since_ms);
        if waited_ms < cell_ms {
            return Look::Wait((cell_ms - waited_ms).min(until_all));
        }
        let Ok(place) = self.places.clone().try_acquire_owned() else {
            if !self.waited_for_a_place.swap(true, Ordering::SeqCst) {
                warn!(
                    event = "bundle_waits_for_a_cell",
                    cell = key.0,
                    epoch = key.1,
                    left_behind = LEFT_BEHIND,
                    "a bundle waits for a slow cell, because too many are left behind already"
                );
            }
            return Look::Wait(cell_ms.min(until_all));
        };
        self.waited_for_a_place.store(false, Ordering::SeqCst);
        handle.packing.is_left_behind();
        info!(
            event = "bundle_leaves_a_cell",
            cell = key.0,
            epoch = key.1,
            waited_ms,
            "a bundle goes on without a cell that takes long"
        );
        let turn = state.turn;
        state.left_behind.insert(turn, place);
        state.turn += 1;
        state.now = None;
        Look::LeftBehind
    }
}
