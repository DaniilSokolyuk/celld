// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Rows on their way from the bundles and the followers of a node to the per-cell
//! layout. One window of them is in memory at a time.

use super::*;

/// A follower whose rows a recovery takes.
pub(super) struct TailSource {
    pub(super) member: String,
    pub(super) reader: TailReader,
    /// The rows of its first part.
    pub(super) rows: Vec<Entry>,
    pub(super) held_fragment_epoch: u64,
    /// The seal and the first part certify the whole range.
    pub(super) witness: bool,
}

/// The rows that lie in the first `data_len` bytes of a bundle, and the others.
pub(super) fn split_at_end(
    rows: Vec<celld_ltx::bundle::BundleRow>,
    data_len: u64,
) -> (
    Vec<celld_ltx::bundle::BundleRow>,
    Vec<celld_ltx::bundle::BundleRow>,
) {
    rows.into_iter().partition(|row| {
        let end = row.offset.checked_add(row.len);
        end.is_some_and(|end| end <= data_len)
    })
}

pub(super) struct RecoveryFold<'a> {
    manager: &'a NodeLogManager,
    /// The dead session and the claim on it. The fold of one cell behind a
    /// leader that lives has none.
    claim: Option<(&'a str, ClaimBeat)>,
    window_bytes: u64,
    gathered: BTreeMap<(String, u64, u64), Vec<u8>>,
    held: u64,
    /// The part of `held` that a window left behind a hole in its chain.
    carried: u64,
    /// Loaded ahead of the first upload: a session with nothing to fold costs no
    /// checkpoint listing.
    progress: Option<recovery_progress::Progress>,
    pub(super) count: usize,
    pub(super) gathered_bytes: u64,
    pub(super) upload_ms: u64,
}

impl<'a> RecoveryFold<'a> {
    pub(super) fn new(
        manager: &'a NodeLogManager,
        claim: Option<(&'a str, ClaimBeat)>,
        window_bytes: u64,
    ) -> Self {
        Self {
            manager,
            claim,
            window_bytes,
            gathered: BTreeMap::new(),
            held: 0,
            carried: 0,
            progress: None,
            count: 0,
            gathered_bytes: 0,
            upload_ms: 0,
        }
    }

    /// The same bytes lie under the same key wherever a row is held.
    pub(super) fn add(&mut self, cell: String, epoch: u64, txid: u64, bytes: Vec<u8>) {
        self.held += bytes.len() as u64;
        if let Some(old) = self.gathered.insert((cell, epoch, txid), bytes) {
            self.held -= old.len() as u64;
        }
    }

    pub(super) async fn beat(&mut self) -> anyhow::Result<()> {
        match &mut self.claim {
            Some((dead, beat)) => self.manager.beat_claim(dead, beat).await,
            None => Ok(()),
        }
    }

    /// Rows that wait behind a hole do not count: only a later row can move them.
    pub(super) fn is_full(&self) -> bool {
        self.held - self.carried >= self.window_bytes
    }

    /// Upload what is held, and return the rows behind a hole in their chain.
    ///
    /// Rows that the drain points already folded into the per-cell prefix are
    /// skipped: one listing per cell bounds uploads to the true un-drained tail,
    /// so recovery cost tracks the flush window, not the epoch's age. The listed
    /// watermark is the end of the epoch's unbroken chain, so it covers
    /// everything at or below it. Any failure aborts the pass before the record
    /// can seal.
    async fn upload(&mut self) -> anyhow::Result<Vec<Stranded>> {
        #[cfg(all(test, celld_internal_tests))]
        self.manager
            .recovery_gather_peak_bytes
            .fetch_max(self.held, Ordering::SeqCst);
        self.gathered_bytes += self.held - self.carried;
        let held = self.held as usize;
        self.held = 0;
        self.carried = 0;
        if self.gathered.is_empty() {
            return Ok(Vec::new());
        }
        let started = mono_ms();
        let gathered = std::mem::take(&mut self.gathered);
        let claim = match &mut self.claim {
            Some((dead, beat)) => {
                if self.progress.is_none() {
                    let loaded =
                        recovery_progress::Progress::load(self.manager, dead, beat).await?;
                    self.progress = Some(loaded);
                }
                let progress = self
                    .progress
                    .as_mut()
                    .expect("the progress record is loaded before the first upload");
                Some((*dead, beat, progress))
            }
            None => None,
        };
        let uploaded = self.manager.upload_gathered(gathered, claim).await?;
        crate::memory::large_buffers_freed(2 * held);
        self.count += uploaded.count;
        self.upload_ms += mono_ms().saturating_sub(started);
        Ok(uploaded.stranded)
    }

    /// Fold a window and release it. A later window can still fill a hole.
    pub(super) async fn next_window(&mut self) -> anyhow::Result<()> {
        let stranded = self.upload().await?;
        self.wait_for_a_later_row(stranded);
        Ok(())
    }

    /// Keep the rows behind a hole.
    pub(super) fn wait_for_a_later_row(&mut self, stranded: Vec<Stranded>) {
        for stranded in stranded {
            for (txid, bytes) in stranded.rows {
                self.add(stranded.cell.clone(), stranded.epoch, txid, bytes);
            }
        }
        self.carried = self.held;
    }

    /// Fold the last window. What it returns waits for rows that nobody has.
    pub(super) async fn finish(&mut self) -> anyhow::Result<Vec<Stranded>> {
        self.upload().await
    }

    /// Fold these rows of a bundle, one range at a time. Returns those that do not
    /// lie in its first `data_len` bytes, or `None` when the bundle is gone.
    pub(super) async fn take_bundle(
        &mut self,
        key: &str,
        rows: Vec<celld_ltx::bundle::BundleRow>,
        data_len: u64,
    ) -> anyhow::Result<Option<Vec<celld_ltx::bundle::BundleRow>>> {
        let (rows, lost) = split_at_end(rows, data_len);
        for range in bundle_reader::ranges(rows, self.window_bytes) {
            if self.is_full() {
                self.next_window().await?;
            }
            let (first, last) = (&range[0], &range[range.len() - 1]);
            let start = first.offset;
            let length = last.offset + last.len - start;
            let read = bundle_reader::read_range(&self.manager.bucket, key, start, length)
                .await
                .with_context(|| format!("read rows of the retained bundle {key}"))?;
            let Some(bytes) = read else {
                return Ok(None);
            };
            self.beat().await?;
            for row in range {
                let at = (row.offset - start) as usize;
                let payload = bytes[at..at + row.len as usize].to_vec();
                self.add(row.cell, row.cell_epoch, row.txid, payload);
            }
            crate::memory::large_buffers_freed(bytes.len());
        }
        Ok(Some(lost))
    }

    /// Fold every row that a follower returns, in the order of the sequences,
    /// which is the order in which each cell wrote them. The inner error says
    /// that the follower could not be read to its end.
    pub(super) async fn take_tail(
        &mut self,
        source: &mut TailSource,
    ) -> anyhow::Result<anyhow::Result<()>> {
        let mut rows = std::mem::take(&mut source.rows);
        loop {
            for entry in rows {
                self.add(entry.cell, entry.cell_epoch, entry.txid, entry.bytes);
                if self.is_full() {
                    self.next_window().await?;
                }
            }
            let beat = self.claim.as_mut().map(|(_, beat)| beat);
            rows = match source.reader.next(self.manager, beat).await? {
                Ok(Some(rows)) => rows,
                Ok(None) => return Ok(Ok(())),
                Err(error) => return Ok(Err(error)),
            };
        }
    }
}
