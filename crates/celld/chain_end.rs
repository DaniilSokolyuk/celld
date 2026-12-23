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
//! Each epoch that goes on makes the chain longer. When it is too long, a new base
//! is made from the objects in the bucket ([`rebase`]), after the cell has stopped
//! and outside of every request.

use anyhow::{anyhow, ensure};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::object_store::ObjectStore;
use celld_ltx::{replica, LtxHost, ObjectStoreClient, ReplicaClient as _, TXID};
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

    /// Does a database of `database` bytes need a new base below this chain?
    pub(crate) fn too_long(self, database: u64) -> bool {
        self.epochs >= MAX_EPOCHS
            || self.objects > MAX_OBJECTS
            || self.bytes
                > database
                    .saturating_mul(MAX_BYTES_RATIO)
                    .max(WHOLE_IMAGE_BYTES)
    }
}

/// The chain of a stopped cell. Its new base can be there only after the cell woke
/// again, so the epochs that go on with it ask when they stop.
#[derive(Clone, Debug, Default)]
pub(crate) struct Chain {
    size: ChainSize,
    /// The bytes of the new base, once it is in the bucket.
    rebased: Arc<OnceLock<u64>>,
}

impl Chain {
    pub(crate) fn new(size: ChainSize) -> Self {
        Self {
            size,
            rebased: Arc::default(),
        }
    }

    pub(crate) fn size(&self) -> ChainSize {
        match self.rebased.get() {
            Some(bytes) => ChainSize::NEW.with(1, *bytes),
            None => self.size,
        }
    }

    pub(crate) fn has_new_base(&self, bytes: u64) {
        let _ = self.rebased.set(bytes);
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

/// Reads from the store that a new base has under way, and the size of each. A node
/// makes one base at a time, so this is all the memory that a base of any size
/// takes, beside the parts of its upload.
const READS: usize = 4;
const READ_BYTES: u64 = 2 << 20;

/// Merges the chain that ends with `through` in `epoch` into one snapshot under that
/// epoch: the object that a handoff snapshot would be. Every object it reads is final,
/// and the snapshot says what the chain says, so an owner that opened the cell since
/// then does not notice. Returns the bytes of the snapshot, also when the chain is one
/// already.
pub(crate) async fn rebase(
    store: &dyn ObjectStore,
    prefix: &str,
    cell: &str,
    (epoch, through): (u64, TXID),
    client: EpochClient,
    host: LtxHost,
    directory: PathBuf,
) -> anyhow::Result<u64> {
    let epochs = crate::ltx_repl::list_epochs(store, prefix, cell).await?;
    let below = epochs.into_iter().filter(|listed| *listed <= epoch);
    let chain = EpochChain::build(below.map(|e| (e, client(e))).collect()).await?;
    ensure!(
        chain.spans().last().map(|(newest, _)| *newest) == Some(epoch)
            && chain.max_txid() == through,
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
    if let ([whole], [_]) = (&plan[..], &chain.spans()[..]) {
        return Ok(whole.size.max(0) as u64);
    }
    let scratch = celld_ltx::point::Scratch {
        directory: Some(directory),
        reads: READS,
        read_bytes: READ_BYTES,
    };
    let now = crate::asyncrt::wall_ms();
    let snapshot =
        celld_ltx::point::snapshot_with(&chain, &plan, through, now, &host, &scratch).await?;
    let written = client(epoch)
        .write_ltx_file_from_file(replica::SNAPSHOT_LEVEL, TXID(1), through, snapshot, host)
        .await
        .map_err(|error| anyhow!("upload the new base: {error}"))?;
    Ok(written.size.max(0) as u64)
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

    /// The cell woke before its new base was there.
    #[test]
    fn a_new_base_counts_for_the_epoch_that_is_open_already() {
        let long = Chain::new(ChainSize {
            epochs: MAX_EPOCHS,
            objects: 20,
            bytes: 9,
        });
        let below = Below::Chain(long.clone());
        assert_eq!(below.size().epochs, MAX_EPOCHS + 1);
        long.has_new_base(5);
        let two = ChainSize {
            epochs: 2,
            objects: 2,
            bytes: 5,
        };
        assert_eq!(below.size(), two);
    }
}
