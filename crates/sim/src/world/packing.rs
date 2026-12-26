//! The rounds in which a node packs its writes for the followers (`ship_loop` in
//! `ltx_repl.rs`), and the packing of a large write beside them (`ltx_repl/packing.rs`).
//!
//! A round packs every cell that has written since the last one, and is over when the
//! slowest is. Then all of them go to the followers. So a large write in a round makes the
//! small ones of all other cells wait. It is packed beside the rounds: the cell is in none
//! meanwhile, and the next one sends what was packed and packs nothing of the cell. What
//! was written meanwhile waits for its own turn.
//!
//! The loops that write to the bucket take the database of a cell for the capture too. So
//! while a cell is packed its upload waits, and a bundle passes over it, also when its large
//! write waits for a place. A bundle can have begun with the cell just before that shows.
//! Then it waits for a short time and goes on without the cell, which counts as packed until
//! the end of that capture (`ltx_repl/bundling.rs`). The next tick is later than that, so here
//! it is the same as if the bundle had passed over the cell. Until a bundle takes the cell only the followers have its writes,
//! so after five in a row without it the cell gets an upload of its own.
//!
//! No follower gets a large write: the bucket alone proves it, by an upload in parts that
//! begins when it is packed (`waits_for_bucket`). Until then the cell is in no round, because
//! a follower would confirm a later write whose predecessor it does not have. A node whose
//! last upload has failed gives the followers what fits.
//!
//! Only a run with `SimConfig::packings` has rounds. In others a write is packed at once.
//!
//! - `refused-beside-a-packing`: nothing is wrong with the fleet, and a small write is
//!   refused because the node packs a large one of another cell.
//! - `only-on-the-nodes`: a small write is not in the bucket long after the bundle that
//!   should have taken it. If all nodes with it die at once, it is lost.
//! - `fleet-proof-unbacked` judges that a round credits no more than was packed, and
//!   `bundle-credit-unheld` that a bundle credits no cell that it passed over.

use std::collections::BTreeMap;

use celld_logic::Epoch;

use super::{Work, World};
use crate::store::Row;
use crate::Mutation;

/// How long the packing of a small write takes, and of a large one: 1 GB took 24 s on a
/// quarter of a CPU, and a proof gives up after 10 s without one on the node.
const SMALL_MS: (u64, u64) = (1, 5);
const LARGE_MS: (u64, u64) = (500, 16_000);
/// It moves at least this often.
const STEP_MS: u64 = 1_000;
/// How many cells are packed beside the rounds at once. A huge write leaves the last place
/// free, so that a smaller one does not wait for huge ones alone.
const PLACES: usize = 3;
const HUGE_MS: u64 = 4_000;
/// In a fleet without a fault a small write is in the bucket after this time: the next
/// bundle takes it, or the one after a flush that was on its way.
const BROUGHT_MS: u64 = 8_000;
/// In how many cases a bundle has begun with a cell before its packing showed. In celld that
/// is rare, because it is a moment.
const UNSEEN: f64 = 0.2;
/// So many bundles in a row can pass a cell over.
const PASSED_OVER: u32 = 5;
/// The upload of a large write has so many parts at most.
const DIRECT_PARTS: u64 = 4;
/// In how many cases a large write fits a follower while the bucket takes nothing.
const FITS: f64 = 0.5;
/// How often the packing of a large write fails. The round takes the cell then, so that its
/// waiters learn the error. Here the round packs it in a short time: a disk that fails at
/// the end of a long packing, and does not fail in the round, holds the others back once.
const FAILS: f64 = 0.05;

type Key = (String, Epoch);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum State {
    #[default]
    Idle,
    /// Beside the rounds, or in one that takes it although it is large.
    Runs,
    /// So many writes are packed. The next round sends them.
    Packed(usize),
    Failed,
}

/// The writes of one cell that no round has taken yet.
#[derive(Default)]
struct Cell {
    asked: bool,
    state: State,
    /// A large write is among them: its position, and how long its packing takes.
    large: Option<(usize, u64)>,
    /// So many writes, with a large one at the end, are on their way to the bucket alone.
    direct: Option<usize>,
    /// The bundles in a row that passed over the cell.
    passed_over: u32,
}

/// The rounds of one process.
#[derive(Default)]
pub(super) struct ProcPacks {
    cells: BTreeMap<Key, Cell>,
    in_round: bool,
    /// The last upload has failed, and none has arrived since.
    refused: bool,
    /// When a large write of a cell was last being packed, on the monotonic clock.
    large_at: BTreeMap<Key, u64>,
    /// The oldest write of each cell that the bucket does not have, and since when.
    behind: BTreeMap<Key, (usize, u64)>,
    /// The cell that a bundle has begun with and does not leave. Only a planted bug has one.
    kept: Option<Key>,
    /// What the bundle on its way passed over. Only a planted bug looks at it.
    passed_over: Vec<(String, Epoch, usize)>,
}

impl ProcPacks {
    fn beside(&self) -> usize {
        let runs = |cell: &&Cell| cell.state == State::Runs;
        self.cells.values().filter(runs).count()
    }
}

/// What a round does with a cell: how many writes it sends, and how many of them the
/// followers have to confirm before the node counts them.
#[derive(Clone)]
pub(super) struct Taken {
    key: Key,
    packed: usize,
    credited: usize,
}

pub(super) enum PackWork {
    /// A packing beside the rounds came further, or ends.
    Step {
        key: Key,
        writes: usize,
        done_ms: u64,
        takes_ms: u64,
    },
    RoundEnds {
        taken: Vec<Taken>,
    },
}

impl World {
    pub(super) fn packs_in_rounds(&self) -> bool {
        self.config.packings > 0.0
    }

    /// How long the packing of what a cell wrote can take: it waits for a place, a packing
    /// that has begun ends, and one more takes all the rest.
    pub(super) fn longest_packing_ms(&self) -> u64 {
        match self.packs_in_rounds() {
            true => 3 * LARGE_MS.1,
            false => 0,
        }
    }

    pub(super) fn pack_work(&mut self, node: usize, work: PackWork) {
        match work {
            PackWork::Step {
                key,
                writes,
                done_ms,
                takes_ms,
            } => self.pack_step(node, key, writes, done_ms, takes_ms),
            PackWork::RoundEnds { taken } => self.round_ends(node, taken),
        }
    }

    /// `cell` has a new write, or the log has new followers, which have nothing of it.
    pub(super) fn ask_to_pack(&mut self, node: usize, cell: &str, epoch: Epoch, written: bool) {
        let large = written && self.pack_rng.chance(self.config.packings);
        let takes_ms = match large {
            true => self.pack_rng.range(LARGE_MS.0, LARGE_MS.1),
            false => 0,
        };
        let len = self.seen(node, cell, epoch).map_or(0, <[_]>::len);
        let packs = &mut self.machines[node].proc_mut().packs;
        let of = packs.cells.entry((cell.to_string(), epoch)).or_default();
        of.asked = true;
        if large {
            let before = of.large.map_or(0, |(_, ms)| ms);
            of.large = Some((len, (before + takes_ms).min(LARGE_MS.1)));
        }
        self.begin_round(node);
    }

    /// Whether a task of the node packs a large write of `cell`, or of any cell.
    pub(super) fn is_packed_now(&self, node: usize, cell: Option<(&str, Epoch)>) -> bool {
        let packs = &self.machines[node].proc().packs;
        packs.cells.iter().any(|((of, at), state)| {
            state.state == State::Runs
                && cell.is_none_or(|(cell, epoch)| of == cell && *at == epoch)
        })
    }

    /// The tick of the bundles: what do only the nodes have for too long?
    pub(super) fn judge_brought(&mut self, node: usize) {
        if !self.packs_in_rounds() || self.config.chaos_ms > 0 {
            return;
        }
        let mono = self.mono(node);
        let brought = self.brought(node);
        let packs = &mut self.machines[node].proc_mut().packs;
        let mut late = Vec::new();
        for (key, len, held) in brought {
            // A large write comes to the bucket when it is packed and its upload is over.
            let large = (packs.cells.get(&key))
                .is_some_and(|cell| cell.large.is_some() || cell.direct.is_some())
                || packs
                    .large_at
                    .get(&key)
                    .is_some_and(|at| mono < at + BROUGHT_MS);
            match packs.behind.get(&key).copied() {
                Some((at, since)) if held < at && !large => {
                    if mono >= since + BROUGHT_MS {
                        late.push((key.0, mono - since));
                    }
                }
                _ if len > held && !large => {
                    packs.behind.insert(key, (held + 1, mono));
                }
                _ => {
                    packs.behind.remove(&key);
                }
            }
        }
        let who = self.who(node);
        for (cell, ms) in late {
            self.checker.only_on_the_nodes(self.t, &who, &cell, ms);
        }
    }

    /// The planted bug: the last bundle still waits for a cell that takes long.
    pub(super) fn keeps_a_slow_cell(&mut self, node: usize) -> bool {
        if self.config.mutation != Some(Mutation::BundleKeepsASlowCell) {
            return false;
        }
        let packs = &mut self.machines[node].proc_mut().packs;
        let runs = |cell: &Cell| cell.state == State::Runs;
        let kept = packs.kept.take();
        packs.kept = match kept.filter(|key| packs.cells.get(key).is_some_and(runs)) {
            Some(key) => Some(key),
            None => {
                let mut packed = packs.cells.iter().filter(|(_, cell)| runs(cell));
                let packed = packed.next().map(|(key, _)| key.clone());
                packed.filter(|_| self.pack_rng.chance(UNSEEN))
            }
        };
        packs.kept.is_some()
    }

    /// The rows of a bundle without those of the cells that are packed now.
    pub(super) fn pass_over_packed(&mut self, node: usize, rows: Vec<Row>) -> Vec<Row> {
        if !self.packs_in_rounds() {
            return rows;
        }
        let packs = &mut self.machines[node].proc_mut().packs;
        let (taken, passed): (Vec<_>, Vec<_>) = rows.into_iter().partition(|(cell, epoch, _)| {
            let Some(cell) = packs.cells.get_mut(&(cell.clone(), *epoch)) else {
                return true;
            };
            let passes = cell.state == State::Runs || cell.large.is_some() || cell.direct.is_some();
            cell.passed_over = if passes { cell.passed_over + 1 } else { 0 };
            !passes
        });
        let passed = passed.into_iter();
        packs.passed_over = passed
            .map(|(cell, epoch, rows)| (cell, epoch, rows.len()))
            .collect();
        self.stats.passed_over += self.machines[node].proc().packs.passed_over.len() as u64;
        let packs = &self.machines[node].proc().packs;
        let often = |cell: &Cell| cell.passed_over >= PASSED_OVER;
        let often = packs.cells.iter().filter(|(_, cell)| often(cell));
        let often: Vec<Key> = often.map(|(key, _)| key.clone()).collect();
        for (cell, epoch) in often {
            self.upload(node, &cell, epoch);
        }
        taken
    }

    pub(super) fn is_passed_over(&self, node: usize, key: &Key) -> bool {
        let cell = self.machines[node].proc().packs.cells.get(key);
        cell.is_some_and(|cell| cell.passed_over > 0)
    }

    /// What the planted bug takes for brought to the bucket besides the bundle.
    pub(super) fn passed_over(&mut self, node: usize) -> Vec<(String, Epoch, usize)> {
        let passed = std::mem::take(&mut self.machines[node].proc_mut().packs.passed_over);
        match self.config.mutation {
            Some(Mutation::PassedOverCounts) => passed,
            _ => Vec::new(),
        }
    }

    /// An upload has these writes. A large one among them is packed with it, and on its way
    /// to the bucket.
    pub(super) fn upload_takes(&mut self, node: usize, key: &Key, writes: usize) {
        let packs = &mut self.machines[node].proc_mut().packs;
        if let Some(cell) = packs.cells.get_mut(key) {
            if let Some((at, _)) = cell.large.take_if(|(at, _)| *at <= writes) {
                cell.direct = Some(cell.direct.map_or(at, |direct| direct.max(at)));
            }
        }
    }

    /// An upload has brought all that the cell wrote, also a large write.
    pub(super) fn went_up(&mut self, node: usize, key: &Key, writes: usize) {
        let packs = &mut self.machines[node].proc_mut().packs;
        packs.refused = false;
        if let Some(cell) = packs.cells.get_mut(key) {
            cell.passed_over = 0;
            cell.direct = cell.direct.filter(|at| *at > writes);
            cell.large = cell.large.filter(|(at, _)| *at > writes);
        }
        self.begin_round(node);
    }

    /// The bucket took nothing. What waits for it alone may go to the followers after all.
    pub(super) fn upload_refused(&mut self, node: usize) {
        let packs = &mut self.machines[node].proc_mut().packs;
        packs.refused = true;
        for cell in packs.cells.values_mut() {
            if cell.direct.is_some() && self.pack_rng.chance(FITS) {
                cell.direct = None;
                cell.asked = true;
            }
        }
        self.begin_round(node);
    }

    fn begin_round(&mut self, node: usize) {
        if self.machines[node].proc().packs.in_round || !self.log_ships(node) {
            return;
        }
        let in_round = self.config.mutation == Some(Mutation::RoundWaitsForTheLargest);
        let keys: Vec<Key> = {
            let packs = &self.machines[node].proc().packs;
            let asked = packs.cells.iter().filter(|(_, cell)| cell.asked);
            asked.map(|(key, _)| key.clone()).collect()
        };
        let mut taken = Vec::new();
        let mut lasts_ms = 0;
        for key in keys {
            let Some(len) = self.seen(node, &key.0, key.1).map(<[_]>::len) else {
                self.machines[node].proc_mut().packs.cells.remove(&key);
                continue;
            };
            let small_ms = self.pack_rng.range(SMALL_MS.0, SMALL_MS.1);
            let packs = &mut self.machines[node].proc_mut().packs;
            let beside = packs.beside();
            let cell = packs.cells.get_mut(&key).expect("listed above");
            let mut credited = len;
            let packed = match (cell.state, cell.large) {
                (State::Runs, _) => continue,
                _ if cell.direct.is_some() => continue,
                (State::Packed(packed), _) => {
                    cell.state = State::Idle;
                    cell.asked = len > packed;
                    if self.config.mutation != Some(Mutation::LaterWritesCredited) {
                        credited = packed;
                    }
                    packed
                }
                // Its own upload waits for the database, and gets it before a packing.
                (State::Idle, Some(_)) if !in_round && cell.passed_over >= PASSED_OVER => continue,
                (State::Idle, Some((_, takes_ms))) if !in_round => {
                    let places = PLACES - usize::from(takes_ms >= HUGE_MS);
                    if beside < places {
                        cell.state = State::Runs;
                        cell.asked = false;
                        self.stats.packed_beside += 1;
                        self.capture_begins(node, &key, len);
                        self.note(|| {
                            let (cell, epoch) = &key;
                            format!("n{node} packs {cell} epoch {epoch} to {len} in {takes_ms} ms")
                        });
                        self.pack_on(node, key, len, 0, takes_ms);
                    }
                    continue;
                }
                (State::Idle | State::Failed, large) => {
                    cell.state = match large {
                        Some(_) => State::Runs,
                        None => State::Idle,
                    };
                    cell.asked = false;
                    if in_round {
                        lasts_ms = lasts_ms.max(large.map_or(0, |(_, takes_ms)| takes_ms));
                    }
                    self.capture_begins(node, &key, len);
                    len
                }
            };
            lasts_ms = lasts_ms.max(small_ms);
            taken.push(Taken {
                key,
                packed,
                credited,
            });
        }
        if !taken.is_empty() {
            self.machines[node].proc_mut().packs.in_round = true;
            self.work(node, lasts_ms, Work::Pack(PackWork::RoundEnds { taken }));
        }
    }

    fn round_ends(&mut self, node: usize, taken: Vec<Taken>) {
        self.machines[node].proc_mut().packs.in_round = false;
        for Taken {
            key,
            packed,
            credited,
        } in taken
        {
            self.packed(node, &key, packed);
            let packs = &mut self.machines[node].proc_mut().packs;
            if let Some(cell) = packs.cells.get_mut(&key) {
                if cell.state == State::Runs {
                    cell.state = State::Idle;
                }
            }
            if self.goes_direct(node, &key, packed) {
                self.stats.went_direct += 1;
                self.note(|| {
                    let (cell, epoch) = &key;
                    format!("n{node} gives {cell} epoch {epoch} to {packed} to the bucket alone")
                });
                // The planted bug takes it for sent.
                if self.config.mutation == Some(Mutation::DirectCountsAsShipped)
                    && self.log_ships(node)
                {
                    self.fleet_proof(node, &key.0, key.1, packed);
                }
                self.upload(node, &key.0, key.1);
                continue;
            }
            self.ship(node, &key.0, key.1, packed);
            // The planted bug counts the writes that came during the packing as sent.
            if credited > packed && self.log_ships(node) {
                self.fleet_proof(node, &key.0, key.1, credited);
            }
        }
        self.begin_round(node);
    }

    /// Whether a large write is among these, and the bucket alone gets it.
    fn goes_direct(&mut self, node: usize, key: &Key, packed: usize) -> bool {
        let packs = &mut self.machines[node].proc_mut().packs;
        let refused = packs.refused;
        let Some(cell) = packs.cells.get_mut(key) else {
            return false;
        };
        let direct = cell.direct.is_some_and(|at| at <= packed);
        if direct && refused && self.pack_rng.chance(FITS) {
            cell.direct = None;
            return false;
        }
        direct
    }

    /// In how many parts the upload goes that brings a large write to the bucket.
    pub(super) fn direct_parts(&mut self, node: usize, key: &Key) -> Option<u64> {
        let cell = self.machines[node].proc().packs.cells.get(key)?;
        cell.direct?;
        Some(self.pack_rng.range(1, DIRECT_PARTS))
    }

    /// The next step of a packing that has come to `done_ms` of `takes_ms`.
    fn pack_on(&mut self, node: usize, key: Key, writes: usize, done_ms: u64, takes_ms: u64) {
        let step = (takes_ms - done_ms).min(STEP_MS);
        let work = PackWork::Step {
            key,
            writes,
            done_ms: done_ms + step,
            takes_ms,
        };
        self.work(node, step, Work::Pack(work));
    }

    fn pack_step(&mut self, node: usize, key: Key, writes: usize, done_ms: u64, takes_ms: u64) {
        let mono = self.mono(node);
        self.captured(node, &key, writes, done_ms, mono);
        if done_ms < takes_ms {
            return self.pack_on(node, key, writes, done_ms, takes_ms);
        }
        let failed = self.pack_rng.chance(FAILS);
        let packs = &mut self.machines[node].proc_mut().packs;
        if let Some(cell) = packs.cells.get_mut(&key) {
            cell.asked = true;
            cell.state = match failed {
                true => State::Failed,
                false => State::Packed(writes),
            };
        }
        if !failed {
            self.packed(node, &key, writes);
        }
        self.begin_round(node);
    }

    /// So many writes of the cell are packed.
    fn packed(&mut self, node: usize, key: &Key, writes: usize) {
        let mono = self.mono(node);
        let packs = &mut self.machines[node].proc_mut().packs;
        if let Some(cell) = packs.cells.get_mut(key) {
            if cell.large.is_some_and(|(at, _)| at <= writes) {
                cell.large = None;
                cell.direct = Some(writes);
                packs.large_at.insert(key.clone(), mono);
            }
        }
        self.capture_ends(node, key, writes);
    }

    /// A proof of a write of `cell`, asked for at `asked`, ran out of time.
    pub(super) fn judge_refused(&mut self, node: usize, cell: &str, epoch: Epoch, asked: u64) {
        let healthy = self.config.chaos_ms == 0 && self.log_ships(node);
        if !self.packs_in_rounds() || !healthy {
            return;
        }
        let packs = &self.machines[node].proc().packs;
        let large = |key: &Key| {
            packs
                .cells
                .get(key)
                .is_some_and(|cell| cell.large.is_some())
                || packs.large_at.get(key).is_some_and(|at| *at >= asked)
        };
        let mut keys = packs.cells.keys();
        let other = keys.find(|key| key.0 != cell && large(key)).cloned();
        if let Some(other) = other.filter(|_| !large(&(cell.to_string(), epoch))) {
            let who = self.who(node);
            (self.checker).refused_beside_a_packing(self.t, &who, cell, &other.0);
        }
    }
}
