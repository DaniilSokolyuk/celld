// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The rows of a dead session on the disk that it ran on. A node that starts
//! again after a crash has them, whatever became of its followers.

use super::*;
use crate::ltx_repl::LocalRows;

/// The rows that the bucket does not have, by cell.
#[derive(Default)]
pub(super) struct OwnDisk {
    pub(super) cells: Vec<LocalRows>,
    /// Rows of cells that went on without them. They stay where they are.
    left: Vec<LocalRows>,
    /// Every row that the session acknowledged is here or in the bucket.
    pub(super) complete: bool,
}

#[derive(PartialEq, Eq)]
enum Look {
    Whole,
    /// A row is missing or damaged.
    Broken,
    /// The bucket lacks rows, and the cell has another owner or epoch now.
    WentOn,
}

impl OwnDisk {
    pub(super) fn rows(&self) -> usize {
        self.cells.iter().map(|cell| cell.files.len()).sum()
    }

    /// Add to the record of a loss what this disk had. Rows that an earlier pass
    /// has given are in the bucket, so they are not among these.
    pub(super) fn note_in(&self, loss: &mut serde_json::Value) {
        let before = loss["own_disk_rows"].as_u64().unwrap_or(0);
        loss["own_disk_rows"] = (before + self.rows() as u64).into();
        loss["own_disk_complete"] = self.complete.into();
        if !self.left.is_empty() {
            let left = self.left.iter().map(|rows| {
                serde_json::json!({
                    "cell": rows.cell,
                    "cell_epoch": rows.epoch,
                    "first_txid": rows.files.first().map(|(txid, _)| txid),
                    "last_txid": rows.files.last().map(|(txid, _)| txid),
                })
            });
            loss["own_disk_left"] = left.collect();
        }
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
            complete: true,
            ..Default::default()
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
            let (rows, look) = look?;
            disk.complete &= look == Look::Whole;
            if look == Look::WentOn {
                disk.left.push(rows);
                continue;
            }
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

    /// Another node can have recovered the log of `dead` without this disk, while
    /// this one was down or waited for it, and recorded a loss. Give the cells what
    /// is here before one of them opens.
    pub(super) async fn offer_own_disk(&self, dead: &str) -> anyhow::Result<()> {
        for _ in 0..3 {
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                return Ok(());
            };
            // Without a loss the bucket has every acknowledged row.
            let loss = epoch_loss_key(dead, folded.record.epoch);
            if self.bucket.get(&loss).await?.is_none() {
                return Ok(());
            }
            let now = crate::ownership_store::now_ms();
            let Some(open) = log_tier::reopen_recovery(&folded.record, &self.node, now) else {
                self.recover_as(dead, RecoverMode::Boot).await?;
                continue;
            };
            let written = write_dead_record(
                &self.bucket,
                dead,
                &folded.wire,
                &open,
                folded.may_have_fleet_acks,
                &folded.token,
            );
            if written.await?.is_none() {
                continue;
            }
            let mut beat = ClaimBeat::new();
            let disk = loop {
                // Who owns a cell counts from here on, not what a pass saw before.
                *self.own_disk.lock().unwrap() = None;
                let Some(disk) = self.own_disk(dead, &mut beat).await? else {
                    break Arc::default();
                };
                if self.fence_cells(dead, &disk, &mut beat).await? {
                    break disk;
                }
            };
            if disk.rows() > 0 {
                let sizes = Sizes::of_window(recovery_window_bytes());
                let mut fold = RecoveryFold::new(self, Some((dead, beat)), sizes);
                fold.take_own_disk(&disk).await?;
                let stranded = fold.finish().await?;
                anyhow::ensure!(
                    stranded.is_empty(),
                    "the rows of {dead} on the own disk do not continue the bucket"
                );
            }
            if disk.rows() + disk.left.len() > 0 {
                self.amend_loss(dead, folded.record.epoch, &disk).await?;
                warn!(
                    dead,
                    rows = disk.rows(),
                    cells_that_went_on = disk.left.len(),
                    complete = disk.complete,
                    "a loss was recorded without the own disk; its rows are in the bucket now"
                );
            }
            // Also after a pass that gave the rows and ended before this.
            self.settle_loss(dead, folded.record.epoch, &disk).await?;
            if self.seal_claimed(dead, folded.record.tiered).await? {
                return Ok(());
            }
        }
        anyhow::bail!("the own disk could not give its rows of {dead}: the log record moved")
    }

    /// Keep every takeover of these cells out until the log is sealed again: one
    /// that found it sealed before fails, and a later one waits. False when a cell
    /// was taken first.
    async fn fence_cells(
        &self,
        dead: &str,
        disk: &OwnDisk,
        beat: &mut ClaimBeat,
    ) -> anyhow::Result<bool> {
        let node = split_node(dead);
        let root = |cell: &str| cell.split('/').next().unwrap_or(cell).to_string();
        let cells: BTreeSet<(String, u64)> = (disk.cells.iter())
            .map(|rows| (root(&rows.cell), rows.epoch))
            .collect();
        let fences = cells.into_iter().map(|(cell, epoch)| async move {
            self.ownership.fence_owner(&cell, node, epoch).await
        });
        let mut fences =
            futures_util::stream::iter(fences).buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
        while let Some(fenced) = self.under_claim(dead, beat, fences.next()).await? {
            if !fenced? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Say for each cell what became of its rows. A cell that went on without them lacks
    /// them, but the disk does not tell if each of them was acknowledged. When the disk
    /// had every row, the others have lost nothing.
    async fn settle_loss(&self, dead: &str, epoch: u64, disk: &OwnDisk) -> anyhow::Result<()> {
        let lost = Event::log_epoch(dead, epoch, &self.node);
        for rows in &disk.left {
            let Some((last, _)) = rows.files.last() else {
                continue;
            };
            let through = rows.files.first().map_or(0, |(first, _)| first - 1);
            let ends = (through, *last);
            let (at, possible) = ((&*rows.cell, rows.epoch), Certainty::Possible);
            lost.lacks(&self.bucket, at, ends, possible, None).await?;
        }
        if disk.complete {
            lost.resolve_the_rest(&self.bucket).await?;
        }
        Ok(())
    }

    /// The record of a loss stays, and says what came back.
    pub(super) async fn amend_loss(
        &self,
        dead: &str,
        epoch: u64,
        disk: &OwnDisk,
    ) -> anyhow::Result<()> {
        let key = epoch_loss_key(dead, epoch);
        let Some((bytes, _)) = self.bucket.get(&key).await? else {
            return Ok(());
        };
        let mut loss: serde_json::Value = serde_json::from_slice(&bytes)?;
        disk.note_in(&mut loss);
        self.bucket.put(&key, serde_json::to_vec(&loss)?).await?;
        Ok(())
    }

    /// Does the record give the cell to `node` at this epoch, or to nobody since?
    async fn is_owner(&self, node: &str, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        let root = cell.split('/').next().unwrap_or(cell);
        let owner = self.ownership.read_owner(root).await?;
        Ok(owner.is_some_and(|owner| {
            owner.epoch == epoch && owner.node.is_none_or(|owner| owner == node)
        }))
    }

    /// The rows that the bucket lacks, up to the first that is missing or damaged.
    async fn uncovered(
        &self,
        node: &str,
        mut rows: LocalRows,
    ) -> anyhow::Result<(LocalRows, Look)> {
        let last = rows.files.last().map_or(0, |(txid, _)| *txid);
        let covered = self.covered(&rows.cell, rows.epoch, last).await?;
        rows.files.retain(|(txid, _)| *txid > covered);
        if rows.files.is_empty() {
            // Of a retired epoch every transaction is covered, up to the last number.
            return Ok((rows, Look::Whole));
        }
        // The record moves on before the rows of the old epoch do, so it does not
        // prove that nothing is missing. But the cell can have other rows since.
        if !self.is_owner(node, &rows.cell, rows.epoch).await? {
            warn!(
                cell = rows.cell,
                epoch = rows.epoch,
                rows = rows.files.len(),
                "the own disk has rows of a cell that went on without them"
            );
            return Ok((rows, Look::WentOn));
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
        Ok((rows, if whole { Look::Whole } else { Look::Broken }))
    }
}
