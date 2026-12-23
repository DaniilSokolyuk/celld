// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The rows of a dead session on the disk that it ran on. A node that starts
//! again after a crash has them, whatever became of its followers.

use super::*;
use crate::ltx_repl::LocalRows;

/// The rows that the bucket does not have, by cell.
pub(super) struct OwnDisk {
    pub(super) cells: Vec<LocalRows>,
    /// Every row that the session acknowledged is here or in the bucket.
    pub(super) complete: bool,
}

impl OwnDisk {
    pub(super) fn rows(&self) -> usize {
        self.cells.iter().map(|cell| cell.files.len()).sum()
    }
}

impl NodeLogManager {
    /// What this disk holds of `dead`, or `None` when another node ran it. An error
    /// is one of the store, and says nothing about the disk.
    pub(super) async fn own_disk(
        &self,
        dead: &str,
        beat: &mut ClaimBeat,
    ) -> anyhow::Result<Option<Arc<OwnDisk>>> {
        // Later the files are those of this process.
        if dead == self.session || self.predecessors_clean.load(Ordering::SeqCst) {
            return Ok(None);
        }
        // A boot asks again and again while it waits for a follower.
        if let Some((session, disk)) = &*self.own_disk.lock().unwrap() {
            if session == dead {
                return Ok(Some(disk.clone()));
            }
        }
        // The node of the session counts, and not the name of this process: a node
        // can get another name on the same disk.
        let node = split_node(dead);
        let of_this_disk = || {
            let session = self.ltx.session_disk.read();
            session.filter(|session| session.session == dead)
        };
        if node != self.node && of_this_disk().is_none() {
            return Ok(None);
        }
        let mut disk = OwnDisk {
            cells: Vec::new(),
            complete: true,
        };
        let ltx = self.ltx.clone();
        let (local, readable) = crate::asyncrt::blocking(move || ltx.local_rows())
            .await
            .map_err(|error| anyhow!("the local rows were not read: {error}"))?;
        disk.complete &= readable;
        let looks = local.into_iter().map(|rows| self.uncovered(node, rows));
        let mut looks =
            futures_util::stream::iter(looks).buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
        loop {
            let look = self.under_claim(dead, beat, looks.next()).await?;
            let Some(look) = look else { break };
            let (rows, whole) = look?;
            disk.complete &= whole;
            disk.cells
                .extend(Some(rows).filter(|rows| !rows.files.is_empty()));
        }
        drop(looks);
        disk.cells
            .sort_by(|a, b| (&a.cell, a.epoch).cmp(&(&b.cell, b.epoch)));
        // Read after the files, because a cell is noted here before its files go,
        // and the old process can still be alive: its lease is over, so it
        // acknowledges nothing more, but it can stop a cell.
        let session = of_this_disk().filter(|session| session.is_of_this_boot());
        disk.complete &= session.is_some();
        // The files of these cells are gone. What they lacked must have arrived.
        for stopped in session.into_iter().flat_map(|session| session.stopped) {
            if !disk.complete {
                break;
            }
            // A cell that was only closed left its files.
            let here = disk.cells.iter().any(|rows| {
                (&rows.cell, rows.epoch) == (&stopped.cell, stopped.epoch)
                    && rows
                        .files
                        .last()
                        .is_some_and(|(txid, _)| *txid >= stopped.through)
            });
            if !here {
                self.beat_claim(dead, beat).await?;
                let through = stopped.through;
                let covered = self.covered(&stopped.cell, stopped.epoch, through);
                disk.complete = covered.await? >= through;
            }
        }
        info!(
            dead,
            cells = disk.cells.len(),
            rows = disk.rows(),
            complete = disk.complete,
            "found the rows of the last session on the own disk"
        );
        let disk = Arc::new(disk);
        *self.own_disk.lock().unwrap() = Some((dead.to_string(), disk.clone()));
        Ok(Some(disk))
    }

    /// How far the bucket has the rows of a cell epoch, of which `needed` is the
    /// last. A later epoch that replaced this one has them all.
    async fn covered(&self, cell: &str, epoch: u64, needed: u64) -> anyhow::Result<u64> {
        let listed = self.ltx.listed_txid(cell, epoch).await?;
        let retired = listed < needed
            && celld_logic::epoch_gc::retired(epoch, self.ltx.retired_mark(cell).await);
        Ok(if retired { u64::MAX } else { listed })
    }

    /// Does the record give the cell to `node` at this epoch, or to nobody since?
    async fn is_owner(&self, node: &str, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        let root = cell.split('/').next().unwrap_or(cell);
        let owner = self.ownership.read_owner(root).await?;
        Ok(owner.is_some_and(|owner| {
            owner.epoch == epoch && owner.node.is_none_or(|owner| owner == node)
        }))
    }

    /// The rows that the bucket lacks, up to the first that is missing or damaged,
    /// and whether there was none.
    async fn uncovered(
        &self,
        node: &str,
        mut rows: LocalRows,
    ) -> anyhow::Result<(LocalRows, bool)> {
        let last = rows.files.last().map_or(0, |(txid, _)| *txid);
        let covered = self.covered(&rows.cell, rows.epoch, last).await?;
        rows.files.retain(|(txid, _)| *txid > covered);
        // The record moves on before the rows of the old epoch do, so it does not
        // prove that nothing is missing. But the cell can have other rows since.
        if !rows.files.is_empty() && !self.is_owner(node, &rows.cell, rows.epoch).await? {
            warn!(
                cell = rows.cell,
                epoch = rows.epoch,
                rows = rows.files.len(),
                "the own disk has rows of a cell that went on without them"
            );
            rows.files.clear();
            return Ok((rows, false));
        }
        let count = rows.files.len();
        let filesystem = crate::asyncrt::fs();
        let rows = crate::asyncrt::blocking(move || {
            let good = (covered + 1..)
                .zip(&rows.files)
                .take_while(|(expected, (txid, path))| {
                    let read = || filesystem.read(path).ok();
                    expected == txid
                        && read().is_some_and(|bytes| {
                            celld_ltx::ltx::decode_file(&bytes).is_ok_and(|file| {
                                (file.header.min_txid.0, file.header.max_txid.0) == (*txid, *txid)
                            })
                        })
                })
                .count();
            rows.files.truncate(good);
            rows
        });
        let rows = rows
            .await
            .map_err(|error| anyhow!("the local rows were not read: {error}"))?;
        let whole = rows.files.len() == count;
        if !whole {
            warn!(
                cell = rows.cell,
                epoch = rows.epoch,
                good = rows.files.len(),
                count,
                "the own disk has a gap or a damaged file"
            );
        }
        Ok((rows, whole))
    }
}
