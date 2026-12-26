// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The transactions of one cell that only the bundles of its node have.
//!
//! A pair uploads what it writes in bundles, and a cell gets objects of its own only when
//! its transactions are folded, or when it leaves. The name of a bundle does not say whose
//! rows it has, so the index at its end is read for each. Only the session of the present
//! owner can have such rows: a takeover first moves those of the session before it.

use std::time::SystemTime;

use super::bundle_reader::{read_footer, read_range};
use super::*;
use crate::ownership_store::{load_node_lease, read_free_owner, FreeOwner};
use celld_ltx::{BundleFetcher, LocatedRow};

/// How many indexes are read at once. One has up to 256 KiB, and more in a large bundle.
const READS: usize = 16;

/// A row, and when its bundle came to the bucket.
#[derive(Clone, Debug)]
pub(crate) struct CellRow {
    pub(crate) located: LocatedRow,
    /// None from the index of a node, which does not keep it.
    pub(crate) written: Option<SystemTime>,
}

/// The rows of `cell` in the bundles of its owner, in order. `reads` is told how many
/// bundles are looked through, before that begins.
pub(crate) async fn of_owner(
    bucket: &Bucket,
    cell: &str,
    reads: &(dyn Fn(usize) + Sync),
) -> anyhow::Result<Vec<CellRow>> {
    let FreeOwner::Held { node } = read_free_owner(bucket, cell).await? else {
        return Ok(Vec::new());
    };
    let Some(lease) = load_node_lease(bucket, &node).await? else {
        return Ok(Vec::new());
    };
    // What a node uploads after its session was sealed is confirmed to nobody.
    let open = lease
        .log_state
        .is_some_and(|state| state != LogState::Sealed);
    if !open {
        return Ok(Vec::new());
    }
    let prefix = format!("log/{node}/{}/bundle/", lease.generation);
    let bundles = bucket.list(&prefix).await?;
    if !bundles.is_empty() {
        reads(bundles.len());
    }
    let footers = bundles.into_iter().map(|bundle| async move {
        let key = bundle.location.as_ref().to_owned();
        let footer = read_footer(bucket, &key).await?;
        // A bundle that has gone since the listing holds nothing that is needed: its rows
        // are under the cells. The caller lists those after this.
        let rows = match footer {
            None => Vec::new(),
            Some(Err(error)) => {
                tracing::warn!(key, error, "a bundle does not say what it has");
                Vec::new()
            }
            Some(Ok(footer)) => footer.rows,
        };
        let written = Some(SystemTime::from(bundle.last_modified));
        let rows = rows.into_iter().filter(|row| row.cell == cell);
        let rows = rows.map(|row| CellRow {
            located: LocatedRow {
                source: key.clone(),
                row,
            },
            written,
        });
        anyhow::Ok(rows.collect::<Vec<_>>())
    });
    let mut footers = futures_util::stream::iter(footers).buffer_unordered(READS);
    let mut found = Vec::new();
    while let Some(rows) = footers.next().await {
        found.extend(rows?);
    }
    found.sort_by_key(|row| (row.located.row.cell_epoch, row.located.row.txid));
    found.dedup_by_key(|row| (row.located.row.cell_epoch, row.located.row.txid));
    Ok(found)
}

/// Reads the rows of one epoch of a cell where [`of_owner`] found them.
pub(crate) struct Rows {
    pub(crate) bucket: Bucket,
    pub(crate) rows: Vec<LocatedRow>,
}

type Answer<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = celld_ltx::Result<T>> + Send + 'a>>;

impl BundleFetcher for Rows {
    fn rows<'a>(&'a self) -> Answer<'a, Vec<LocatedRow>> {
        Box::pin(async move { Ok(self.rows.clone()) })
    }

    fn fetch<'a>(&'a self, located: &'a LocatedRow) -> Answer<'a, Vec<u8>> {
        self.fetch_range(located, 0, located.row.len)
    }

    fn fetch_range<'a>(
        &'a self,
        located: &'a LocatedRow,
        offset: u64,
        len: u64,
    ) -> Answer<'a, Vec<u8>> {
        Box::pin(async move {
            let len = len.min(located.row.len.saturating_sub(offset));
            let at = located.row.offset + offset;
            let read = read_range(&self.bucket, &located.source, at, len).await;
            let read = read.map_err(|error| celld_ltx::Error::Other(error.to_string().into()))?;
            read.ok_or(celld_ltx::Error::TxNotAvailable)
        })
    }
}
