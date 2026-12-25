// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What the bucket has of a cell, and where no restore can go on.

use std::collections::BTreeMap;

use anyhow::Context as _;
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::client::object_store::{list_stream, ObjectStoreConfig};
use celld_ltx::client::Levels;
use celld_ltx::ltx::FileInfo;
use celld_ltx::{ObjectStoreClient, ReplicaClient as _, TXID};

use crate::bucket::Bucket;
use crate::cell_restore::Point;

/// How many earlier epochs are read to find the end of a history without its base.
const EPOCHS_BELOW: usize = 16;

pub(super) fn client(bucket: &Bucket, stream: &str, epoch: u64) -> ObjectStoreClient {
    let config = ObjectStoreConfig {
        bucket: bucket.name.clone(),
        path: format!("{}cells/{stream}/ltx/e{epoch}", bucket.prefix),
        ..Default::default()
    };
    ObjectStoreClient::with_store(config, bucket.store.clone())
}

pub(super) struct History<'a> {
    bucket: &'a Bucket,
    cell: &'a str,
    pub(super) epochs: BTreeMap<u64, Levels>,
}

/// Rows that no restore can reach.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Gap {
    pub(super) from: Option<Point>,
    pub(super) to: Point,
}

impl<'a> History<'a> {
    pub(super) async fn read(bucket: &'a Bucket, cell: &'a str) -> anyhow::Result<Self> {
        let path = format!("{}cells/{cell}/ltx", bucket.prefix);
        let mut epochs = BTreeMap::new();
        for (epoch, levels) in list_stream(bucket.store.as_ref(), &path).await? {
            let levels = match levels {
                Some(levels) => levels,
                None => client(bucket, cell, epoch).ltx_files_by_level().await?,
            };
            epochs.insert(epoch, levels);
        }
        Ok(Self {
            bucket,
            cell,
            epochs,
        })
    }

    /// The last point that had an object before a time, and when the bucket got that.
    pub(super) fn end(&self, before_ms: u64) -> Option<(Point, Option<u64>)> {
        let since = |file: &FileInfo| {
            let since = file
                .created_at?
                .duration_since(std::time::UNIX_EPOCH)
                .ok()?;
            Some(since.as_millis() as u64)
        };
        self.epochs.iter().rev().find_map(|(epoch, levels)| {
            let files = levels.iter().flatten();
            let files = files.filter(|file| since(file).is_none_or(|at| at < before_ms));
            let last = files.max_by_key(|file| file.max_txid)?;
            let point = Point {
                epoch: *epoch,
                txid: last.max_txid.0,
            };
            Some((point, since(last)))
        })
    }

    /// How far the objects up to transaction `last` of epoch `upto` go without a
    /// break, and what they end with. `None`: there are none.
    pub(super) async fn reach(&self, upto: u64, last: u64) -> anyhow::Result<Option<Reach>> {
        let epochs = self.epochs.range(..=upto).map(|(epoch, levels)| {
            let client = client(self.bucket, self.cell, *epoch);
            (*epoch, client, Some(levels.clone()))
        });
        let chain = match EpochChain::build_listed(epochs.collect(), TXID(last)).await {
            Ok(chain) => chain,
            Err(celld_ltx::Error::TxNotAvailable) => return Ok(None),
            Err(error) => return Err(error).context("read the history of the cell"),
        };
        let mut files = Vec::new();
        for level in 0..=celld_ltx::replica::SNAPSHOT_LEVEL {
            files.extend(chain.ltx_files(level, TXID(0)).await?);
        }
        let spans = chain.spans();
        let at = |txid: u64| {
            let span = spans.iter().rev().find(|(_, first)| first.0 <= txid);
            let epoch = span.or(spans.first()).map_or(upto, |(epoch, _)| *epoch);
            Point { epoch, txid }
        };
        let through = unbroken(files);
        Ok(Some(Reach {
            whole: (through > 0).then(|| at(through)),
            end: at(chain.max_txid().0),
            base: spans
                .first()
                .map_or((upto, 1), |(epoch, lo)| (*epoch, lo.0)),
        }))
    }

    pub(super) async fn gap(&self) -> anyhow::Result<Option<Gap>> {
        let Some(reach) = self.reach(u64::MAX, u64::MAX).await? else {
            return Ok(None);
        };
        if reach.whole == Some(reach.end) {
            return Ok(None);
        }
        let mut from = reach.whole;
        let (epoch, first) = reach.base;
        if from.is_none() {
            // The end of an earlier epoch is missing, so nothing leads up to this one.
            for epoch in self.epochs.range(..epoch).rev().take(EPOCHS_BELOW) {
                let below = self.reach(*epoch.0, first.saturating_sub(1)).await?;
                from = below.and_then(|below| below.whole);
                if from.is_some() {
                    break;
                }
            }
        }
        Ok(Some(Gap {
            from,
            to: reach.end,
        }))
    }
}

pub(super) struct Reach {
    pub(super) whole: Option<Point>,
    end: Point,
    /// The lowest epoch of the chain, and its first transaction.
    base: (u64, u64),
}

/// The last transaction that a restore from the first one reaches.
fn unbroken(mut files: Vec<FileInfo>) -> u64 {
    files.sort_by_key(|file| (file.min_txid, file.max_txid));
    files
        .iter()
        .fold(0, |through, file| match file.min_txid.0 <= through + 1 {
            true => through.max(file.max_txid.0),
            false => through,
        })
}
