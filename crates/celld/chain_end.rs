// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Where the chain of a stopped cell ends, and how long it may become.
//!
//! A cell that sleeps leaves its database on the disk. The next epoch opens that
//! file, and goes on where the chain in the bucket ends, as a paged one does. The
//! file has to be exactly the database at that end: a page that differs is never
//! uploaded, and a restore then joins two states without an error. So
//! [`ChainEnd`] is made only by the close that proved it, and it lives in this
//! process alone. A file that an earlier process left has none.
//!
//! Each epoch that goes on makes the chain longer. When it is too long, its last epochs
//! become one object, made from those in the bucket ([`Listed::fold`]), after the cell
//! has stopped and outside of every request. A facet can be deleted, by another node too,
//! and an object that arrives after that would bring it back or break it. So nothing is
//! uploaded for a facet that is not open: it makes its chain shorter while it opens.

use crate::node_log::scratch::{Budget, Reserved};
use anyhow::{anyhow, ensure};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::db::Continuation;
use celld_ltx::host::MemoryFile;
use celld_ltx::object_store::ObjectStore;
use celld_ltx::paged::EpochChainReader;
use celld_ltx::{
    replica, FileInfo, HostFile, LtxHost, ObjectStoreClient, ReplicaClient as _, UploadFile, TXID,
};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

/// The size of a database, in bytes, up to which its image is one cheap object. A
/// handoff uploads it, and the next epoch may open with it.
pub(crate) const WHOLE_IMAGE_BYTES: u64 = 4 << 20;

/// A restore lists every level of each epoch.
const MAX_EPOCHS: u64 = 8;
const MAX_OBJECTS: u64 = 128;
/// Bytes of a chain for each byte of the database.
const MAX_BYTES_RATIO: u64 = 2;
/// The epochs that a fold leaves, so that not every sleep needs one.
const KEEP_EPOCHS: usize = 4;
/// The level of a fold of several epochs. Nothing else writes it, and a restore takes
/// from every level the file that reaches the furthest.
pub(crate) const FOLD_LEVEL: i32 = celld_ltx::client::epochs::FOLD_LEVEL;

/// What a restore of a cell has to read, counted high: an object that a fold has
/// replaced still counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ChainSize {
    pub epochs: u64,
    pub objects: u64,
    pub bytes: u64,
}

impl ChainSize {
    /// The chain that an epoch opens which begins with the whole database.
    pub(crate) const NEW: Self = Self {
        epochs: 1,
        objects: 0,
        bytes: 0,
    };

    /// This chain with one more epoch, which has only its marker.
    pub(crate) fn continued(self) -> Self {
        Self {
            epochs: self.epochs + 1,
            objects: self.objects + 1,
            ..self
        }
    }

    pub(crate) fn with(self, objects: u64, bytes: u64) -> Self {
        Self {
            objects: self.objects + objects,
            bytes: self.bytes + bytes,
            ..self
        }
    }

    /// Does the chain of a database of `database` bytes need a fold?
    pub(crate) fn too_long(self, database: u64) -> bool {
        self.epochs >= MAX_EPOCHS
            || self.objects > MAX_OBJECTS
            || self.bytes
                > database
                    .saturating_mul(MAX_BYTES_RATIO)
                    .max(WHOLE_IMAGE_BYTES)
    }
}

/// The chain of a stopped cell. Its fold can be there only after the cell woke again,
/// so the epochs that go on with it ask when they stop.
#[derive(Clone, Debug, Default)]
pub(crate) struct Chain {
    size: ChainSize,
    /// The chain after its fold, once that is in the bucket.
    folded: Arc<OnceLock<ChainSize>>,
}

impl Chain {
    pub(crate) fn new(size: ChainSize) -> Self {
        Self {
            size,
            folded: Arc::default(),
        }
    }

    pub(crate) fn size(&self) -> ChainSize {
        self.folded.get().copied().unwrap_or(self.size)
    }

    pub(crate) fn is_folded(&self, size: ChainSize) {
        let _ = self.folded.set(size);
    }
}

/// A closed database file is the state after `txid`, the last transaction of its
/// epoch, and the bucket holds the chain up to there.
#[derive(Clone, Debug)]
pub(crate) struct ChainEnd {
    /// The last epoch of the chain that has an object. The database can have been open
    /// in later ones, in which nobody wrote.
    pub epoch: u64,
    pub txid: TXID,
    /// The pages of the database.
    pub commit: u32,
    pub chain: Chain,
}

/// The chain below an epoch, and what the epoch itself opened with.
#[derive(Clone, Debug)]
pub(crate) enum Below {
    /// The epoch begins a chain.
    Nothing,
    /// It goes on with this one, after a marker.
    Chain(Chain),
}

impl ChainEnd {
    /// How a database goes on from here, once somebody writes to it.
    pub(crate) fn goes_on(&self) -> Continuation {
        Continuation {
            txid: TXID(self.txid.0 + 1),
            commit: self.commit,
            source: self.epoch,
        }
    }
}

impl Below {
    pub(crate) fn size(&self) -> ChainSize {
        match self {
            Self::Nothing => ChainSize::NEW,
            Self::Chain(chain) => chain.size().continued(),
        }
    }
}

/// How to make the client of one epoch of one cell.
pub(crate) type EpochClient = Arc<dyn Fn(u64) -> ObjectStoreClient + Send + Sync>;

/// What a fold holds in memory when the disk has no room for it.
const MEMORY_BYTES: u64 = 4 << 20;

/// From which epoch of a chain a fold begins, given the objects and the bytes of each,
/// the oldest first. All bytes from there on are written again, so what was written
/// decides, and not how often the cell slept: an older epoch joins when the newer ones
/// have grown as large. The base is the whole database. It joins when half of its size
/// was written since, or when it is small, much larger than the database is now, or in
/// too many pieces. `small` is the size of a database whose image costs nothing.
/// Without `base` it never joins.
fn fold_from(epochs: &[ChainSize], database: u64, small: u64, base: bool) -> usize {
    let Some(mut from) = epochs.len().checked_sub(1) else {
        return 0;
    };
    let mut newer = epochs[from].bytes;
    while from > 0 {
        let older = epochs[from - 1];
        let joins = if from == 1 {
            base && (older.bytes <= newer.saturating_mul(2)
                || older.bytes <= 2 * small
                || older.bytes > database.saturating_mul(MAX_BYTES_RATIO)
                || older.objects > MAX_OBJECTS / 2)
        } else {
            older.bytes <= newer || from + 1 > KEEP_EPOCHS
        };
        if !joins {
            break;
        }
        newer += older.bytes;
        from -= 1;
    }
    from
}

/// Where a fold puts its object until the upload.
pub(crate) struct Room {
    pub host: LtxHost,
    pub directory: PathBuf,
    pub budget: Arc<Budget>,
}

impl Room {
    /// The bytes of the inputs are at least those of the object.
    fn take(&self, bytes: u64) -> std::io::Result<(HostFile, Option<Reserved>)> {
        let reserved = self.budget.reserve(bytes, &self.directory)?;
        let files = self.host.filesystem();
        Ok((files.temporary_file(Some(&self.directory))?, Some(reserved)))
    }
}

/// A chain in the bucket, as a restore reads it.
pub(crate) struct Listed {
    chain: EpochChain<ObjectStoreClient>,
    plan: Vec<FileInfo>,
    /// The objects and the bytes of each epoch.
    epochs: Vec<ChainSize>,
}

fn whole(epochs: &[ChainSize]) -> ChainSize {
    let sum = |sum: ChainSize, size: &ChainSize| sum.with(size.objects, size.bytes);
    ChainSize {
        epochs: epochs.len() as u64,
        ..epochs.iter().fold(ChainSize::default(), sum)
    }
}

/// How a fold is made.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Rule {
    /// The bytes of the database, and of one whose image costs nothing.
    pub database: u64,
    pub small: u64,
    /// The base may join, which uploads the whole database.
    pub base: bool,
}

impl Listed {
    pub(crate) fn new(chain: EpochChain<ObjectStoreClient>, plan: Vec<FileInfo>) -> Self {
        // The files of an epoch never reach into the next one.
        let spans = chain.spans();
        let mut epochs = vec![ChainSize::default(); spans.len()];
        for file in &plan {
            let span = spans.iter().rposition(|(_, lo)| *lo <= file.min_txid);
            let size = &mut epochs[span.unwrap_or(0)];
            *size = size.with(1, file.size.max(0) as u64);
        }
        Self {
            chain,
            plan,
            epochs,
        }
    }

    /// The chain that ends with `through` in `epoch`.
    pub(crate) async fn read(
        store: &dyn ObjectStore,
        prefix: &str,
        cell: &str,
        (epoch, through): (u64, TXID),
        client: &EpochClient,
    ) -> anyhow::Result<Self> {
        let wanted = |listed| listed <= epoch;
        let (_, chain) =
            crate::ltx_repl::list_chain(store, prefix, cell, wanted, |e| client(e)).await?;
        let chain = chain?;
        let newest = chain.spans().last().map(|(newest, _)| *newest);
        ensure!(
            newest == Some(epoch) && chain.max_txid() == through,
            "the chain ends with t{} and not with t{} of e{epoch}",
            chain.max_txid().0,
            through.0,
        );
        let plan = replica::calc_restore_plan(&chain, through).await?;
        ensure!(
            plan.last().is_some_and(|file| file.max_txid == through),
            "no plan reaches t{} of e{epoch}",
            through.0,
        );
        Ok(Self::new(chain, plan))
    }

    pub(crate) fn size(&self) -> ChainSize {
        whole(&self.epochs)
    }

    /// Joins the last epochs of the chain into one object, or all of it into a snapshot,
    /// the object that a handoff would leave. Every object it reads is final, and the new
    /// one says what they say, so an owner that opened the cell since then does not
    /// notice. It changes nothing in the bucket. `None` when the chain is short, or when
    /// there is no room for what would make it shorter.
    pub(crate) async fn fold(
        &self,
        rule: Rule,
        client: &EpochClient,
        room: &Room,
    ) -> anyhow::Result<Option<Fold>> {
        let size = self.size();
        if !size.too_long(rule.database) {
            return Ok(None);
        }
        let bytes = |from: usize| whole(&self.epochs[from..]).bytes;
        let from = |base| fold_from(&self.epochs, rule.database, rule.small, base);
        let mut chosen = (from(rule.base), None);
        chosen.1 = room.take(bytes(chosen.0)).ok();
        if chosen.1.is_none() {
            // Without the base the chain gets no fewer bytes, but fewer epochs and
            // objects, and these need little room.
            if size.epochs < MAX_EPOCHS && size.objects <= MAX_OBJECTS {
                return Ok(None);
            }
            let mut without = from(false);
            let mut file = room.take(bytes(without)).ok();
            if file.is_none() {
                while without + 1 < self.epochs.len() && bytes(without) > MEMORY_BYTES {
                    without += 1;
                }
                if bytes(without) <= MEMORY_BYTES {
                    file = Some((HostFile::from_io(MemoryFile::default()), None));
                }
            }
            chosen = (without, file);
        }
        let (from, Some((output, reserved))) = chosen else {
            return Ok(None);
        };
        if from == 0 && !rule.base {
            return Ok(None);
        }
        let spans = self.chain.spans();
        let first = spans[from].1;
        let joined = self.plan.iter().filter(|file| file.min_txid >= first);
        let files: Vec<_> = joined.cloned().collect();
        if files.len() < 2 {
            return Ok(None);
        }
        let (level, source) = match from {
            0 => (replica::SNAPSHOT_LEVEL, 0),
            _ => (FOLD_LEVEL, spans[from - 1].0),
        };
        let mut readers = Vec::new();
        for (epoch, lo) in &spans[from..] {
            readers.push((*lo, client(*epoch).blocking_range_reader().await?));
        }
        let reader = EpochChainReader::new(readers);
        let now = crate::asyncrt::wall_ms();
        let last = files[files.len() - 1].max_txid;
        let joined = crate::asyncrt::blocking(move || {
            celld_ltx::point::join(&reader, &files, now, source, output)
        });
        let object = joined.await.map_err(|error| anyhow!("join: {error}"))??;
        Ok(Some(Fold {
            object,
            level,
            range: (first, last),
            below: whole(&self.epochs[..from]),
            epochs: spans.len() - from,
            host: room.host.clone(),
            _reserved: reserved,
        }))
    }
}

/// One object that joins the last epochs of a chain, not in the bucket yet.
pub(crate) struct Fold {
    object: UploadFile,
    level: i32,
    range: (TXID, TXID),
    /// The chain below the object.
    below: ChainSize,
    /// The epochs that it joins.
    pub epochs: usize,
    host: LtxHost,
    _reserved: Option<Reserved>,
}

impl Fold {
    /// Puts the object under the epoch of `client`: the last one that it joins, or one
    /// after it. Returns its bytes and the chain that ends with it.
    pub(crate) async fn publish(
        self,
        client: ObjectStoreClient,
    ) -> anyhow::Result<(u64, ChainSize)> {
        let (first, last) = self.range;
        let written = client
            .write_ltx_file_from_file(self.level, first, last, self.object, self.host)
            .await
            .map_err(|error| anyhow!("upload the fold: {error}"))?;
        let bytes = written.size.max(0) as u64;
        let chain = ChainSize {
            epochs: self.below.epochs + 1,
            ..self.below.with(1, bytes)
        };
        Ok((bytes, chain))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chain_is_bounded_in_epochs_objects_and_bytes() {
        let database = 40 << 20;
        let whole = ChainSize::NEW.with(1, database);
        assert!(!whole.too_long(database));
        let mut chain = whole;
        for _ in 1..MAX_EPOCHS {
            assert!(!chain.too_long(database));
            chain = Below::Chain(Chain::new(chain)).size();
        }
        assert!(chain.too_long(database));
        assert!(whole.with(MAX_OBJECTS, 0).too_long(database));
        assert!(!whole.with(1, database).too_long(database));
        assert!(whole.with(1, database + 1).too_long(database));
    }

    fn epochs(bytes: &[u64]) -> Vec<ChainSize> {
        let size = |bytes| ChainSize::NEW.with(2, bytes);
        bytes.iter().map(|bytes| size(*bytes)).collect()
    }

    #[test]
    fn a_fold_goes_as_far_back_as_was_written() {
        let from =
            |epochs: &[ChainSize], database| fold_from(epochs, database, WHOLE_IMAGE_BYTES, true);
        let database = 2 << 30;
        let row = 20_000;
        // A few rows since: the base stays where it is, and they become one object.
        let rows = epochs(&[database, row, row, row, row, row, row, row]);
        assert_eq!(from(&rows, database), 1);
        // Earlier folds are larger and stay, as long as there are few of them.
        let tiers = epochs(&[database, 50 * row, 7 * row, row, row, row, row, row]);
        assert_eq!(from(&tiers, database), 3);
        let many = epochs(&[
            database,
            900 * row,
            300 * row,
            100 * row,
            30 * row,
            10 * row,
            3 * row,
            row,
        ]);
        assert_eq!(from(&many, database), 3);
        // Half of the database was written since.
        assert_eq!(from(&epochs(&[database, row, database / 2]), database), 0);
        // The base costs nothing, or is mostly pages that the database lacks.
        assert_eq!(from(&epochs(&[5 << 20, row, row]), 5 << 20), 0);
        assert_eq!(from(&epochs(&[database, row, row]), 90 << 20), 0);
        // It has too many objects to be read again and again.
        let mut pieces = epochs(&[database, row, row]);
        pieces[0].objects = 100;
        assert_eq!(from(&pieces, database), 0);
        assert_eq!(from(&epochs(&[database]), database), 0);
        // The disk has no room for a new base.
        let half = epochs(&[database, row, database / 2]);
        assert_eq!(fold_from(&half, database, WHOLE_IMAGE_BYTES, false), 1);
    }

    /// The cell woke before the fold was there.
    #[test]
    fn a_fold_counts_for_the_epoch_that_is_open_already() {
        let long = Chain::new(ChainSize {
            epochs: MAX_EPOCHS,
            objects: 20,
            bytes: 9,
        });
        let below = Below::Chain(long.clone());
        assert_eq!(below.size().epochs, MAX_EPOCHS + 1);
        long.is_folded(ChainSize::NEW.with(1, 5));
        let two = ChainSize {
            epochs: 2,
            objects: 2,
            bytes: 5,
        };
        assert_eq!(below.size(), two);
    }
}
