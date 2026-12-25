// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Which superseded LTX epoch prefixes an owner may delete.
//!
//! Every activation opens a new epoch prefix, and a restore reads only the
//! epochs of its chain: it walks down from the newest epoch and stops at the
//! first span that opens at TXID 1, the chain's base. Every epoch below the
//! base is never read again, yet nothing removed it, so a bucket grew with
//! database size times activations (denoland/celld#240). The same is true above the
//! base of an epoch that the walk passes over: a later one holds its transactions in one
//! object, or its owner was fenced.
//!
//! The decision is pure; the owner supplies the facts by I/O. The chain is the
//! one the restore code builds (`EpochChain::spans`), over every listed epoch
//! including the owner's own. A second walk written here could disagree with
//! the restore walk, and the disagreement deletes a base: a fenced owner's
//! late snapshot in an intermediate epoch opens at TXID 1 yet sits outside the
//! chain, so "the newest epoch that opens at TXID 1" is not the base.
//!
//! The owner deletes nothing until the chain's newest span is its own epoch.
//! That proves its own opener (a TXID-1 snapshot, or a paged activation's
//! marker) is listed, so a successor that claims the cell later lists it too
//! and restores from a base at or above this one. The caller must read
//! `own.json` after this point and before the delete; that order, not a
//! conditional write, is the fence. Every uncertain fact keeps the epoch: a
//! leak costs bytes, a wrong delete makes a cell unrestorable.

pub type Epoch = u64;

/// One epoch prefix under a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedEpoch {
    pub epoch: Epoch,
    /// The upload time of its newest object.
    pub newest_ms: u64,
    /// The upload time of the first object of the next epoch that opens at
    /// TXID 1, or, above the base, of the object that opens the next epoch of the
    /// chain. Until then a restore read this epoch.
    pub superseded_ms: u64,
}

/// What is recorded of a stream before any of its epochs is deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Mark {
    /// The chain's base: every epoch below it is retired.
    pub base: Epoch,
    /// Every epoch below this one had a successor that held all its rows, whether a
    /// restore still reads it or not. 0 if no epoch above the base was deleted.
    pub replaced: Epoch,
}

/// What an owner does after activation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// The chain's base. Rows for epochs below it are covered by the base's
    /// image, so bundle GC and recovery may treat them as retired.
    pub retired_below: Epoch,
    /// The mark that must be recorded before any delete, `None` if it is.
    pub record: Option<Mark>,
    /// Epoch prefixes to delete, ascending.
    pub delete: Vec<Epoch>,
}

/// The least grace of an epoch above the base. A fold that started before can still
/// arrive and name it, and the clock of the node can run ahead of the store's.
pub const REPLACED_GRACE_MS: u64 = 60 * 60 * 1000;

/// How old an epoch must be that no restore reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grace {
    pub below_ms: u64,
    /// The least above the base: [`REPLACED_GRACE_MS`], less in a test.
    pub replaced_ms: u64,
}

impl Grace {
    pub fn new(grace_ms: u64) -> Self {
        Self {
            below_ms: grace_ms,
            replaced_ms: REPLACED_GRACE_MS,
        }
    }

    /// May an epoch go that no upload and no successor has touched since `at_ms`?
    pub fn is_over(&self, above_base: bool, at_ms: u64, now_ms: u64) -> bool {
        let grace_ms = match above_base {
            true => self.below_ms.max(self.replaced_ms),
            false => self.below_ms,
        };
        now_ms.saturating_sub(at_ms) >= grace_ms
    }
}

/// Plans one stream's epoch GC, or `None` when nothing may be decided yet.
///
/// `chain` holds the restore chain's epochs, oldest first. `recorded` is the
/// stream's current retired mark. `pinned_reads` is true while the owner's
/// own activation still reads objects by the chain it built at activation:
/// a paged cell faults pages from those objects until its background fill
/// completes. The chain can gain a later base in the meantime (a fenced
/// owner's late snapshot that ends exactly at the cut links in above the old
/// base, when the marker at the cut names no source epoch), and deleting below
/// the new base would remove objects the fill still reads. An epoch is deleted
/// only when it is not in the chain, is neither the owner's epoch nor the one
/// before it, and both its newest object and its successor are at least
/// as old as `grace` says. Its own age says nothing: a cell that was idle for a month
/// can have been superseded a second ago, by a `celld cell restore` that only
/// this epoch can undo. The previous-epoch rule is a margin against a lagging
/// listing, not the safety argument.
pub fn plan(
    own_epoch: Epoch,
    chain: &[Epoch],
    listed: &[ListedEpoch],
    recorded: Option<Mark>,
    pinned_reads: bool,
    now_ms: u64,
    grace: Grace,
) -> Option<Plan> {
    if pinned_reads || chain.last() != Some(&own_epoch) {
        return None;
    }
    let base = *chain.first()?;
    // A recorded mark above the base means an earlier owner saw a higher
    // base. The base never falls under a consistent listing, so this owner's
    // view is stale; it decides nothing.
    if recorded.is_some_and(|mark| mark.base > base) {
        return None;
    }
    let delete: Vec<Epoch> = listed
        .iter()
        .filter(|l| !chain.contains(&l.epoch) && l.epoch + 1 < own_epoch)
        .filter(|l| grace.is_over(l.epoch > base, l.newest_ms.max(l.superseded_ms), now_ms))
        .map(|l| l.epoch)
        .collect();
    let above = delete.iter().filter(|epoch| **epoch > base).max();
    let mark = Mark {
        base,
        replaced: above
            .map_or(0, |epoch| epoch + 1)
            .max(recorded.map_or(0, |mark| mark.replaced)),
    };
    Some(Plan {
        retired_below: base,
        record: Some(mark).filter(|mark| recorded != Some(*mark)),
        delete,
    })
}

/// Is a node-log row for `epoch` covered by a stream's retired mark? The mark
/// is read per stream by its exact name; a facet nests under its root's
/// path, and a prefix match would apply the root's mark to the facet.
pub fn retired(epoch: Epoch, recorded: Option<Mark>) -> bool {
    recorded.is_some_and(|mark| epoch < mark.base.max(mark.replaced))
}
