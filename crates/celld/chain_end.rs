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
//! become one object, made from those in the bucket ([`prepare`]), after the cell has
//! stopped and outside of every request.

use crate::node_log::scratch::{Budget, Reserved};
use anyhow::{anyhow, ensure};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::object_store::ObjectStore;
use celld_ltx::{replica, HostFile, LtxHost, ObjectStoreClient, ReplicaClient as _, TXID};
use std::path::Path;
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
const FOLD_LEVEL: i32 = replica::SNAPSHOT_LEVEL - 1;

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

/// Reads from the store that a fold has under way, and the size of each. A node makes
/// one fold at a time, so this is all the memory that one of any size takes, beside the
/// parts of its upload.
const READS: usize = 4;
const READ_BYTES: u64 = 2 << 20;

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

/// The chain of a cell that stopped, for a fold.
pub(crate) struct Stopped {
    pub prefix: String,
    pub cell: String,
    pub epoch: u64,
    pub through: TXID,
    /// The bytes of the database, and of one whose image costs nothing.
    pub database: u64,
    pub small: u64,
}

/// One object that joins the last epochs of a chain, on the disk.
pub(crate) struct Fold {
    object: HostFile,
    level: i32,
    first: TXID,
    /// The chain below the object.
    below: ChainSize,
    /// The epochs that it joins.
    pub epochs: usize,
    _room: Reserved,
}

pub(crate) enum Prepared {
    /// Another fold was quicker.
    Short(ChainSize),
    Fold(Fold),
}

/// Joins the last epochs of the chain into one object, or all of it into a snapshot, the
/// object that a handoff would leave. Every object it reads is final, and the new one
/// says what they say, so an owner that opened the cell since then does not notice. It
/// changes nothing in the bucket, so it can be dropped at any time.
pub(crate) async fn prepare(
    store: &dyn ObjectStore,
    stopped: &Stopped,
    client: &EpochClient,
    host: &LtxHost,
    directory: &Path,
    budget: &Arc<Budget>,
) -> anyhow::Result<Prepared> {
    let (epoch, through) = (stopped.epoch, stopped.through);
    let epochs = crate::ltx_repl::list_epochs(store, &stopped.prefix, &stopped.cell).await?;
    let below = epochs.into_iter().filter(|listed| *listed <= epoch);
    let chain = EpochChain::build(below.map(|e| (e, client(e))).collect()).await?;
    let spans = chain.spans();
    ensure!(
        spans.last().map(|(newest, _)| *newest) == Some(epoch) && chain.max_txid() == through,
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
    // The files of each epoch, which never reach into the next one.
    let mut sizes = vec![ChainSize::default(); spans.len()];
    for file in &plan {
        let span = spans.iter().rposition(|(_, lo)| *lo <= file.min_txid);
        let size = &mut sizes[span.unwrap_or(0)];
        *size = size.with(1, file.size.max(0) as u64);
    }
    let whole = |sizes: &[ChainSize]| {
        let sum = |sum: ChainSize, size: &ChainSize| sum.with(size.objects, size.bytes);
        ChainSize {
            epochs: sizes.len() as u64,
            ..sizes.iter().fold(ChainSize::default(), sum)
        }
    };
    let size = whole(&sizes);
    if !size.too_long(stopped.database) {
        return Ok(Prepared::Short(size));
    }
    // The inputs and the output are on the disk together.
    let room = |from: usize| budget.reserve(2 * whole(&sizes[from..]).bytes, directory);
    let from = |base| fold_from(&sizes, stopped.database, stopped.small, base);
    let (from, room) = match (from(true), room(from(true))) {
        (from, Ok(room)) => (from, room),
        // Without the base the chain gets fewer epochs and objects, but no fewer bytes.
        (0, Err(_)) if size.epochs >= MAX_EPOCHS || size.objects > MAX_OBJECTS => {
            (from(false), room(from(false))?)
        }
        (_, Err(error)) => return Err(error.into()),
    };
    let first = spans[from].1;
    let joined = plan.iter().filter(|file| file.min_txid >= first);
    let files: Vec<_> = joined.cloned().collect();
    let scratch = celld_ltx::point::Scratch {
        directory: Some(directory.to_path_buf()),
        reads: READS,
        read_bytes: READ_BYTES,
    };
    let now = crate::asyncrt::wall_ms();
    let (level, source) = match from {
        0 => (replica::SNAPSHOT_LEVEL, 0),
        _ => (FOLD_LEVEL, spans[from - 1].0),
    };
    let object =
        celld_ltx::point::merge(&chain, &files, through, now, source, host, &scratch).await?;
    Ok(Prepared::Fold(Fold {
        object,
        level,
        first,
        below: whole(&sizes[..from]),
        epochs: spans.len() - from,
        _room: room,
    }))
}

impl Fold {
    /// Puts the object under the last epoch, and returns its bytes and the chain with it.
    /// A request that nobody waits for can still reach the bucket, so a deletion of the
    /// cell has to wait for this one.
    pub(crate) async fn publish(
        self,
        client: ObjectStoreClient,
        through: TXID,
        host: LtxHost,
    ) -> anyhow::Result<(u64, ChainSize)> {
        let written = client
            .write_ltx_file_from_file(self.level, self.first, through, self.object, host)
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
