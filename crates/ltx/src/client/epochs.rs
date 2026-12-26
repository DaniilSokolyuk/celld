//! A restore view over the epochs of one cell.
//!
//! A paged activation continues the chain it paged in: its first object
//! follows the cut's last txid instead of opening the epoch with a
//! whole-database snapshot (see [`crate::db::Db::seed_continuation`]). The
//! objects a restore needs can therefore span epochs. The chain walks down
//! from the newest epoch until one that opens with a snapshot, takes every
//! level of each visited epoch from one listing, clips an epoch to the txids before the
//! next epoch's first (a fold that landed after the cut was never part of
//! it), and routes every read by txid. The planner and the page map then
//! run over it unchanged.
use crate::client::Levels;
use crate::client::ReplicaClient;
use crate::error::Error;
use crate::error::Result;
use crate::ltx::FileInfo;
use crate::ltx::Header;
use crate::ltx::HEADER_SIZE;
use crate::TXID;
use async_trait::async_trait;

/// The level of a file with the transactions of several epochs. Nothing else is there.
pub const FOLD_LEVEL: i32 = crate::replica::SNAPSHOT_LEVEL - 1;

struct Span<C> {
    epoch: u64,
    client: C,
    /// The first txid this epoch serves; the span before it ends just short.
    lo: TXID,
    /// Files by level, clipped to this span.
    levels: Levels,
}

pub struct EpochChain<C> {
    spans: Vec<Span<C>>,
}

impl<C: ReplicaClient> EpochChain<C> {
    /// Walks `epochs` (ascending) down from the newest until an epoch that
    /// opens with a snapshot, listing every level of each visited epoch. The
    /// link below a continued epoch is the epoch whose objects, clipped to
    /// the txids before the continuation's first, end exactly at the cut; an
    /// epoch below that ends elsewhere is skipped. A fenced owner's late
    /// snapshot can land in an intermediate epoch, whole but older than the
    /// cut, and taking it as the base loses the writes between it and the
    /// cut (CelldPersistencePaged.tla, `BreakLinkByOrder`). A late snapshot
    /// can also end exactly at the cut with other writes, so when the
    /// continuation's marker names the epoch it continued, only that epoch
    /// links. A marker from before markers named it keeps the rule of the
    /// cut alone. An epoch without objects contributes nothing; no chain at
    /// all is `TxNotAvailable`.
    ///
    /// An epoch can also hold one file with the transactions of the epochs before it,
    /// down to some cut. Then the epoch continues the one that the header of this file
    /// names, and those between them are not read.
    pub async fn build(epochs: Vec<(u64, C)>) -> Result<Self> {
        Self::build_until(epochs, TXID(u64::MAX)).await
    }

    /// The chain as it was after `last` of the newest epoch. A file that joins `last` to
    /// a later transaction came later, and what it joined is still there.
    ///
    /// Such a file can also arrive late, when the epoch that it names is gone already.
    /// The files that it joined are the chain then, and it is left out.
    pub async fn build_until(epochs: Vec<(u64, C)>, last: TXID) -> Result<Self> {
        let epochs = epochs.into_iter();
        let listed = epochs.map(|(epoch, client)| (epoch, client, None));
        Self::build_listed(listed.collect(), last).await
    }

    /// [`Self::build_until`] with the files of the epochs that the caller has listed
    /// already, by level.
    pub async fn build_listed(epochs: Vec<(u64, C, Option<Levels>)>, last: TXID) -> Result<Self> {
        let mut listed: Vec<Listed<C>> = epochs
            .into_iter()
            .map(|(epoch, client, levels)| Listed {
                epoch,
                client,
                levels,
            })
            .collect();
        loop {
            let spans = walk(&mut listed, last).await?;
            let whole = spans.last().is_some_and(|span| span.lo == TXID(1));
            // The lowest file that names an epoch which does not lead to the base.
            let astray = spans
                .iter()
                .rev()
                .find_map(|span| Some((span.at, span.joined?)));
            let Some((at, (level, first))) = astray.filter(|_| !whole) else {
                return Self::of(spans, listed);
            };
            let levels = listed[at].levels.as_mut().expect("the walk has listed it");
            levels[level].retain(|file| file.min_txid != first);
        }
    }

    fn of(walked: Vec<Walked>, mut listed: Vec<Listed<C>>) -> Result<Self> {
        let mut spans = Vec::with_capacity(walked.len());
        // Each step of the walk went further down.
        for span in walked {
            let epoch = listed.drain(span.at..).next().expect("a listed epoch");
            spans.push(Span {
                epoch: epoch.epoch,
                client: epoch.client,
                lo: span.lo,
                levels: span.levels,
            });
        }
        if spans.is_empty() {
            return Err(Error::TxNotAvailable);
        }
        spans.reverse();
        Ok(Self { spans })
    }

    /// The epochs in the chain, oldest first, each with the first txid it
    /// serves.
    pub fn spans(&self) -> Vec<(u64, TXID)> {
        self.spans.iter().map(|s| (s.epoch, s.lo)).collect()
    }

    /// The last txid of the chain: the cut a continuation starts after.
    pub fn max_txid(&self) -> TXID {
        self.spans
            .iter()
            .flat_map(|s| s.levels.iter().flatten())
            .map(|f| f.max_txid)
            .max()
            .unwrap_or(TXID(0))
    }

    fn span(&self, txid: TXID) -> &Span<C> {
        self.spans
            .iter()
            .rev()
            .find(|s| s.lo <= txid)
            .unwrap_or(&self.spans[0])
    }
}

/// An epoch, and its files once the walk has needed them.
struct Listed<C> {
    epoch: u64,
    client: C,
    levels: Option<Levels>,
}

/// One step of a walk: the epoch at `at` of the list.
struct Walked {
    at: usize,
    lo: TXID,
    levels: Levels,
    /// The level and the first transaction of the file that joined the epochs below.
    joined: Option<(usize, TXID)>,
}

/// One walk from the newest epoch down, as [`EpochChain::build`] describes it.
async fn walk<C: ReplicaClient>(epochs: &mut [Listed<C>], last: TXID) -> Result<Vec<Walked>> {
    let mut spans: Vec<Walked> = Vec::new();
    // The epoch that the last span continued, when its first file names one.
    let mut source = None;
    for at in (0..epochs.len()).rev() {
        let epoch = &mut epochs[at];
        if source.is_some_and(|source| source != epoch.epoch) {
            continue;
        }
        if epoch.levels.is_none() {
            epoch.levels = Some(epoch.client.ltx_files_by_level().await?);
        }
        let mut levels = epoch.levels.clone().expect("listed above");
        match spans.last() {
            None => {
                for files in &mut levels {
                    files.retain(|f| f.max_txid <= last);
                }
            }
            Some(above) => {
                // Clip to the txids before the continuation's first, then
                // the link must end at the cut.
                for files in &mut levels {
                    files.retain(|f| f.max_txid < above.lo);
                }
                let ends = levels.iter().flatten().map(|f| f.max_txid).max();
                if ends != Some(TXID(above.lo.0 - 1)) {
                    continue;
                }
            }
        }
        let Some(lo) = levels.iter().flatten().map(|f| f.min_txid).min() else {
            continue;
        };
        let mut joined = None;
        source = None;
        if lo != TXID(1) {
            source = source_of(&epoch.client, &levels, lo).await?;
            let fold = levels.get(FOLD_LEVEL as usize);
            if source.is_some() && fold.into_iter().flatten().any(|f| f.min_txid == lo) {
                joined = Some((FOLD_LEVEL as usize, lo));
            }
        }
        spans.push(Walked {
            at,
            lo,
            levels,
            joined,
        });
        if lo == TXID(1) {
            break;
        }
    }
    Ok(spans)
}

/// The epoch that the first file of a continuation names, `None` when it names none.
/// That is the marker at the epoch's first txid, alone or merged with the rows after it,
/// or a file that joined the epochs before this one.
async fn source_of<C: ReplicaClient>(
    client: &C,
    levels: &[Vec<FileInfo>],
    lo: TXID,
) -> Result<Option<u64>> {
    let first = |files: &[FileInfo]| files.iter().rfind(|f| f.min_txid == lo).cloned();
    let marker = levels[0]
        .iter()
        .find(|f| (f.min_txid, f.max_txid) == (lo, lo));
    let merged = levels.iter().rev().filter_map(|files| first(files));
    // The marker alone answers. A merge of an older version forgot what it began with.
    let files: Vec<FileInfo> = match marker {
        Some(marker) => vec![marker.clone()],
        None => merged.collect(),
    };
    for file in files {
        let len = HEADER_SIZE as u64;
        let header = client
            .read_range(file.level, file.min_txid, file.max_txid, 0, len)
            .await?;
        let source = Header::parse(&header)?.node_id;
        if source != 0 {
            return Ok(Some(source));
        }
    }
    Ok(None)
}

#[async_trait]
impl<C: ReplicaClient> ReplicaClient for EpochChain<C> {
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>> {
        Ok(self
            .spans
            .iter()
            .flat_map(|s| s.levels.get(level as usize).into_iter().flatten())
            .filter(|f| f.min_txid >= seek)
            .cloned()
            .collect())
    }

    async fn open_ltx_file(&self, level: i32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>> {
        self.span(min_txid)
            .client
            .open_ltx_file(level, min_txid, max_txid)
            .await
    }

    async fn read_range(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        self.span(min_txid)
            .client
            .read_range(level, min_txid, max_txid, offset, len)
            .await
    }

    async fn write_ltx_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        self.span(min_txid)
            .client
            .write_ltx_file(level, min_txid, max_txid, data)
            .await
    }

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()> {
        for file in files {
            self.span(file.min_txid)
                .client
                .delete_ltx_files(std::slice::from_ref(file))
                .await?;
        }
        Ok(())
    }

    async fn delete_all(&self) -> Result<()> {
        Err(Error::Other("an epoch chain is a restore view".into()))
    }
}
