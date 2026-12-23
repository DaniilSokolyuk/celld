//! Which epochs a restore chain links: `EpochChain::build` in
//! `crates/ltx/src/client/epochs.rs`, without its listings and its reads.
//!
//! This is a copy of the rule, not the rule itself: production keeps it in a
//! crate with I/O, and the simulator depends on `celld-logic` alone. A change
//! to `build` belongs here too. The walk goes down from the newest epoch until
//! one that opens at txid 1. It clips each lower epoch to the txids before the
//! first one that the epoch above serves, and links it only when what is left
//! ends exactly at that cut. When the marker of the epoch above names the
//! epoch that it continued, only that epoch can link.

use celld_logic::Epoch;

pub type Txid = u64;

/// One epoch of the chain, which serves `lo` through `hi`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Link {
    pub lo: Txid,
    pub hi: Txid,
    /// It opens at txid 1, so the walk is over.
    pub base: bool,
    /// It has an object at `lo` alone: the marker of a paged activation,
    /// which can name its source.
    pub marker: bool,
}

/// The walk down the epochs of one cell, newest first.
#[derive(Debug, Clone, Default)]
pub struct Walk {
    /// The first txid that the last linked epoch serves.
    above: Option<Txid>,
    /// The epoch that the marker of the last linked epoch names.
    source: Option<Epoch>,
}

impl Walk {
    /// Whether to list `epoch`, the next one down.
    pub fn wants(&self, epoch: Epoch) -> bool {
        self.source.is_none_or(|source| source == epoch)
    }

    /// Decide on an epoch from the txid range `(min, max)` of each of its
    /// objects.
    pub fn visit(&mut self, files: impl IntoIterator<Item = (Txid, Txid)>) -> Option<Link> {
        let files: Vec<(Txid, Txid)> = (files.into_iter())
            .filter(|(_, max)| self.above.is_none_or(|above| *max < above))
            .collect();
        let hi = files.iter().map(|(_, max)| *max).max()?;
        if self.above.is_some_and(|above| hi + 1 != above) {
            return None;
        }
        let lo = files.iter().map(|(min, _)| *min).min()?;
        self.above = Some(lo);
        self.source = None;
        let base = lo == 1;
        let marker = !base && files.contains(&(lo, lo));
        Some(Link {
            lo,
            hi,
            base,
            marker,
        })
    }

    /// The marker of the epoch just linked names `source`.
    pub fn continues_from(&mut self, source: Epoch) {
        self.source = Some(source);
    }
}
