// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Rows on their way from the bundles and the followers of a node to the per-cell
//! layout. One window of them is in memory at a time.

use super::recovery_spool::{read_segment, Rows, Spool};
use super::scratch::{Scratch, Segment};
use super::*;
use std::collections::VecDeque;

/// A follower whose rows a recovery takes.
pub(super) struct TailSource {
    pub(super) member: String,
    pub(super) reader: TailReader,
    /// The parts that no fold has taken yet, on the disk of this node, and then
    /// the last one that was read.
    copied: VecDeque<Segment>,
    pub(super) scratch: Option<Scratch>,
    rows: Vec<Entry>,
    pub(super) held_fragment_epoch: u64,
    /// The seal and the first part certify the whole range.
    pub(super) witness: bool,
    /// The follower stopped in the middle. What it returned before is here.
    stopped: bool,
    /// The whole tail, which a later pass can read again, and how many parts of
    /// it this one has read.
    copy: Option<(Arc<TailCopy>, usize)>,
}

/// The whole tail of a complete witness, on this node. The follower can be gone
/// when a pass fails for another reason, and the next pass needs only this.
pub(super) struct TailCopy {
    pub(super) member: String,
    /// The log epoch of the sealed fragment, so nothing can come after it.
    pub(super) epoch: u64,
    parts: Vec<Segment>,
    scratch: Option<tokio::sync::Mutex<Scratch>>,
    /// The part after those.
    rows: Vec<Entry>,
}

impl TailSource {
    pub(super) fn new(
        member: &str,
        reader: TailReader,
        rows: Vec<Entry>,
        held_fragment_epoch: u64,
        witness: bool,
    ) -> Self {
        Self {
            member: member.into(),
            reader,
            copied: VecDeque::new(),
            scratch: None,
            rows,
            held_fragment_epoch,
            witness,
            stopped: false,
            copy: None,
        }
    }

    /// The copy of an earlier pass, for which nobody has to be asked.
    pub(super) fn of_copy(leader: &str, copy: Arc<TailCopy>) -> Self {
        let reader = TailReader::new(&copy.member, "", leader, true);
        let mut source = Self::new(&copy.member, reader, Vec::new(), copy.epoch, true);
        source.copy = Some((copy, 0));
        source
    }

    /// When the whole tail is here, share it with the passes after this one.
    pub(super) fn share(&mut self) -> Option<Arc<TailCopy>> {
        if self.copy.is_none() && self.witness && self.reader.is_done() {
            let copy = TailCopy {
                member: self.member.clone(),
                epoch: self.held_fragment_epoch,
                parts: std::mem::take(&mut self.copied).into(),
                scratch: self.scratch.take().map(tokio::sync::Mutex::new),
                rows: std::mem::take(&mut self.rows),
            };
            self.copy = Some((Arc::new(copy), 0));
        }
        self.copy.as_ref().map(|(copy, _)| copy.clone())
    }

    /// Copy the tail to the disk of this node. The fold can take minutes, at the
    /// pace of the uploads, and a follower that goes away meanwhile with its disk
    /// may have the only copy.
    ///
    /// Without room the rest stays with the follower, and the fold reads it
    /// there. The inner error says that the follower stopped. The outer one is
    /// the end of the pass.
    pub(super) async fn copy(
        &mut self,
        manager: &NodeLogManager,
        beat: &mut ClaimBeat,
        spare: u64,
    ) -> anyhow::Result<anyhow::Result<()>> {
        loop {
            // The last part stays in memory: a small tail needs no disk.
            let next = if self.copy.is_some() || self.reader.is_done() {
                return Ok(Ok(()));
            } else {
                let rows = std::mem::take(&mut self.rows);
                let leader = self.reader.leader().to_string();
                let kept = self.keep(manager, rows, spare);
                // A slow disk can outlast the claim.
                match manager.under_claim(&leader, beat, kept).await?? {
                    Ok(()) => self.reader.next(manager, Some(&mut *beat)).await?,
                    Err(error) => {
                        info!(member = self.member, %error, "a tail stays with its follower");
                        return Ok(Ok(()));
                    }
                }
            };
            match next {
                Ok(rows) => self.rows = rows.unwrap_or_default(),
                Err(error) => {
                    self.stopped = true;
                    return Ok(Err(error));
                }
            }
        }
    }

    /// What this pass has copied.
    pub(super) fn copied_bytes(&self) -> u64 {
        self.scratch.as_ref().map_or(0, |scratch| scratch.length)
    }

    pub(super) fn is_whole(&self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.stopped, "it stopped in the middle of its tail");
        Ok(())
    }

    /// Write one part. When there is no room it stays in memory, and the inner
    /// error says why.
    async fn keep(
        &mut self,
        manager: &NodeLogManager,
        rows: Vec<Entry>,
        spare: u64,
    ) -> anyhow::Result<std::io::Result<()>> {
        let bytes = encoded_len(&rows) as u64;
        let rows = Arc::new(rows);
        let part = rows.clone();
        let kept = async {
            if self.scratch.is_none() {
                self.scratch = Some(Scratch::open(manager)?);
            }
            let scratch = self.scratch.as_mut().expect("it was opened");
            let write = move |writer: &mut scratch::Writer| {
                let mut buffer = Vec::new();
                for entry in part.iter() {
                    buffer.clear();
                    encode_entry(entry, &mut buffer);
                    writer.put(&buffer)?;
                }
                writer.end();
                Ok(())
            };
            scratch.append(bytes, spare, write).await
        };
        let kept = kept.await;
        match kept {
            Ok(segments) => {
                self.copied.extend(segments);
                crate::memory::large_buffers_freed(2 * bytes as usize);
                Ok(Ok(()))
            }
            Err(error) => {
                // Without its rows the pass must not go on.
                self.rows = Arc::into_inner(rows)
                    .ok_or_else(|| anyhow!("a part of a tail was lost while it was written"))?;
                Ok(Err(error))
            }
        }
    }

    /// The next rows, in the order of their sequences, from the disk first.
    pub(super) async fn next(
        &mut self,
        manager: &NodeLogManager,
        beat: Option<&mut ClaimBeat>,
    ) -> anyhow::Result<anyhow::Result<Option<Vec<Entry>>>> {
        if let Some((copy, read)) = &mut self.copy {
            let part = *read;
            *read += 1;
            let (Some(segment), Some(scratch)) = (copy.parts.get(part), &copy.scratch) else {
                let last = part == copy.parts.len() && !copy.rows.is_empty();
                return Ok(Ok(last.then(|| copy.rows.clone())));
            };
            let mut scratch = scratch.lock().await;
            let rows = read_part(manager, self.reader.leader(), beat, &mut scratch, *segment).await;
            if rows.is_err() {
                // The next pass must not fail for the same reason.
                manager.forget_tail_copy(self.reader.leader());
            }
            return rows.map(|rows| Ok(Some(rows)));
        }
        if let (Some(segment), Some(scratch)) = (self.copied.pop_front(), &mut self.scratch) {
            let rows = read_part(manager, self.reader.leader(), beat, scratch, segment).await?;
            return Ok(Ok(Some(rows)));
        }
        self.scratch = None;
        let rows = std::mem::take(&mut self.rows);
        if !rows.is_empty() {
            return Ok(Ok(Some(rows)));
        }
        if self.stopped {
            return Ok(Ok(None));
        }
        self.reader.next(manager, beat).await
    }
}

/// Read one part from the disk, which can be slow, and hold the claim meanwhile.
async fn read_part(
    manager: &NodeLogManager,
    leader: &str,
    beat: Option<&mut ClaimBeat>,
    scratch: &mut Scratch,
    segment: Segment,
) -> anyhow::Result<Vec<Entry>> {
    let read = scratch.read(segment);
    let bytes = match beat {
        Some(beat) => manager.under_claim(leader, beat, read).await??,
        None => read.await?,
    };
    let mut rest = bytes.as_slice();
    let mut rows = Vec::new();
    while !rest.is_empty() {
        rows.push(decode_entry(&mut rest)?);
    }
    Ok(rows)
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

/// The scratch file of the small cells. The copy of a tail leaves this much of the
/// disk budget to it.
pub(super) const SPOOL_BYTES: u64 = 256 << 20;

/// When a window goes to the bucket, and when to the disk.
///
/// A window uploads one object for each cell in it. A few cells with much in it
/// are worth that. A thousand cells with 13 KB each are not: a log of 1000 MB
/// would take 75 objects for each of them, all to be read by a restore, and
/// 75,000 requests. Their rows collect on the disk, and then each cell uploads
/// its share of that.
#[derive(Clone, Copy)]
pub(super) struct Sizes {
    /// The rows in memory, in bytes.
    pub(super) window: u64,
    /// The rows on the disk, in bytes. They need this much of it beside the log
    /// itself, which is why it is no more.
    pub(super) spool: u64,
    /// A cell with this much in a window goes to the bucket at once.
    pub(super) object: u64,
    /// So do all of them when there are no more than this.
    pub(super) cells: usize,
}

impl Sizes {
    pub(super) fn of_window(window: u64) -> Self {
        Self {
            window,
            spool: SPOOL_BYTES,
            object: 1 << 20,
            cells: RECOVERY_UPLOAD_CONCURRENCY,
        }
    }
}

pub(super) struct RecoveryFold<'a> {
    manager: &'a NodeLogManager,
    /// The dead session and the claim on it. The fold of one cell behind a
    /// leader that lives has none.
    claim: Option<(&'a str, ClaimBeat)>,
    sizes: Sizes,
    gathered: Rows,
    held: u64,
    /// The part of `held` that a window left behind a hole in its chain.
    carried: u64,
    spool: Option<Spool>,
    /// The disk took no rows, so every window goes to the bucket.
    no_spool: bool,
    /// Loaded ahead of the first upload: a session with nothing to fold costs no
    /// checkpoint listing.
    progress: Option<recovery_progress::Progress>,
    pub(super) count: usize,
    pub(super) gathered_bytes: u64,
    pub(super) spooled_bytes: u64,
    pub(super) upload_ms: u64,
}

impl<'a> RecoveryFold<'a> {
    pub(super) fn new(
        manager: &'a NodeLogManager,
        claim: Option<(&'a str, ClaimBeat)>,
        sizes: Sizes,
    ) -> Self {
        Self {
            manager,
            claim,
            sizes,
            gathered: BTreeMap::new(),
            held: 0,
            carried: 0,
            spool: None,
            no_spool: false,
            progress: None,
            count: 0,
            gathered_bytes: 0,
            spooled_bytes: 0,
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
        self.held - self.carried >= self.sizes.window
    }

    /// Upload rows, and return those behind a hole in their chain.
    ///
    /// Rows that the drain points already folded into the per-cell prefix are
    /// skipped: one listing per cell bounds uploads to the true un-drained tail,
    /// so recovery cost tracks the flush window, not the epoch's age. The listed
    /// watermark is the end of the epoch's unbroken chain, so it covers
    /// everything at or below it. Any failure aborts the pass before the record
    /// can seal.
    async fn upload(&mut self, rows: Rows) -> anyhow::Result<Vec<Stranded>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let held = rows.values().map(Vec::len).sum::<usize>();
        let started = mono_ms();
        self.load_progress().await?;
        let claim = match (&mut self.claim, &mut self.progress) {
            (Some((dead, beat)), Some(progress)) => Some((*dead, beat, progress)),
            _ => None,
        };
        let uploaded = self.manager.upload_gathered(rows, claim).await?;
        crate::memory::large_buffers_freed(2 * held);
        self.count += uploaded.count;
        self.upload_ms += mono_ms().saturating_sub(started);
        Ok(uploaded.stranded)
    }

    /// What the passes before this one have folded.
    async fn load_progress(&mut self) -> anyhow::Result<()> {
        if let (Some((dead, beat)), None) = (&mut self.claim, &self.progress) {
            let loaded = recovery_progress::Progress::load(self.manager, dead, beat).await?;
            self.progress = Some(loaded);
        }
        Ok(())
    }

    /// Take what is held out of memory.
    fn take_window(&mut self) -> Rows {
        #[cfg(all(test, celld_internal_tests))]
        self.manager
            .recovery_gather_peak_bytes
            .fetch_max(self.held, Ordering::SeqCst);
        self.gathered_bytes += self.held - self.carried;
        self.held = 0;
        self.carried = 0;
        std::mem::take(&mut self.gathered)
    }

    /// Fold a window and release it. A later window can still fill a hole.
    pub(super) async fn next_window(&mut self) -> anyhow::Result<()> {
        let mut rows = self.take_window();
        self.spool(&mut rows).await?;
        let mut stranded = self.upload(rows).await?;
        let spooled = self.spool.as_ref().map_or(0, Spool::length);
        if spooled >= self.sizes.spool || spooled > 0 && self.no_spool {
            stranded.extend(self.drain_spool().await?);
        }
        self.wait_for_a_later_row(stranded);
        Ok(())
    }

    /// Fold the last window. What it returns waits for rows that nobody has.
    pub(super) async fn finish(&mut self) -> anyhow::Result<Vec<Stranded>> {
        let mut rows = self.take_window();
        // The last rows of the cells on the disk belong into the same objects.
        if self.spool.is_some() {
            self.spool(&mut rows).await?;
        }
        let mut stranded = self.upload(rows).await?;
        stranded.extend(self.drain_spool().await?);
        // The disk can have refused the last ones.
        let rows = self.take_window();
        stranded.extend(self.upload(rows).await?);
        // The rows of a cell can lie in several uploads, and the one that fills a
        // hole can come after the rows behind it. Together they are in order.
        let count = |stranded: &[Stranded]| stranded.iter().map(|s| s.rows.len()).sum::<usize>();
        loop {
            let before = count(&stranded);
            if before == 0 {
                return Ok(stranded);
            }
            self.wait_for_a_later_row(stranded);
            let rows = self.take_window();
            stranded = self.upload(rows).await?;
            if count(&stranded) >= before {
                return Ok(stranded);
            }
        }
    }

    /// Move the rows of many small cells to the disk. The later rows of a cell
    /// that has some there follow them, or they would arrive before them. When
    /// the disk takes none, they stay, and the spool is to be drained first.
    async fn spool(&mut self, rows: &mut Rows) -> anyhow::Result<()> {
        let Some(small) = self.take_small_cells(rows) else {
            return Ok(());
        };
        let small = Arc::new(small);
        if self.spool.is_none() {
            match Spool::open(self.manager) {
                Ok(spool) => self.spool = Some(spool),
                Err(error) => warn!(%error, "a recovery cannot open a scratch file"),
            }
        }
        let written = match &mut self.spool {
            Some(spool) => {
                let write = spool.write(small.clone());
                match &mut self.claim {
                    Some((dead, beat)) => self.manager.under_claim(dead, beat, write).await?,
                    None => write.await,
                }
            }
            None => Err(std::io::ErrorKind::NotFound.into()),
        };
        let bytes = small.values().map(Vec::len).sum::<usize>();
        match written {
            Ok(()) => {
                self.spooled_bytes += bytes as u64;
                crate::memory::large_buffers_freed(2 * bytes);
            }
            Err(error) => {
                warn!(%error, "the disk takes no rows of a recovery; each window goes to the bucket");
                self.no_spool = true;
                // They come after the rows on the disk, so they wait in memory.
                let small = Arc::try_unwrap(small).unwrap_or_else(|small| (*small).clone());
                for ((cell, epoch, txid), bytes) in small {
                    self.add(cell, epoch, txid, bytes);
                }
            }
        }
        Ok(())
    }

    fn take_small_cells(&self, rows: &mut Rows) -> Option<Rows> {
        if self.sizes.window >= self.sizes.spool || self.no_spool {
            return None;
        }
        let mut cells: BTreeMap<(&str, u64), u64> = BTreeMap::new();
        for ((cell, epoch, _), bytes) in rows.iter() {
            *cells.entry((cell, *epoch)).or_default() += bytes.len() as u64;
        }
        let started = |cell: &str, epoch| {
            let spool = self.spool.as_ref();
            spool.is_some_and(|spool| spool.holds(cell, epoch))
        };
        cells.retain(|(cell, epoch), bytes| *bytes < self.sizes.object || started(cell, *epoch));
        let follow = cells.keys().any(|(cell, epoch)| started(cell, *epoch));
        if cells.len() <= self.sizes.cells && !follow {
            return None;
        }
        let cells: BTreeSet<(String, u64)> = cells
            .into_keys()
            .map(|(cell, epoch)| (cell.to_string(), epoch))
            .collect();
        let (small, rest) = std::mem::take(rows)
            .into_iter()
            .partition(|((cell, epoch, _), _)| cells.contains(&(cell.clone(), *epoch)));
        *rows = rest;
        Some(small)
    }

    /// Upload the rows on the disk, cell by cell. As many cells are on their way
    /// as fit in a window: the next one starts when one is done, because waiting
    /// for the slowest of each window would double the time.
    async fn drain_spool(&mut self) -> anyhow::Result<Vec<Stranded>> {
        let Some(spool) = self.spool.take() else {
            return Ok(Vec::new());
        };
        self.load_progress().await?;
        let (mut scratch, cells) = spool.into_parts();
        let started = mono_ms();
        let mut cells = cells.into_iter().peekable();
        let mut uploads = futures_util::stream::FuturesUnordered::new();
        let mut on_the_way = 0;
        let mut large = Vec::new();
        let mut total = Uploaded::default();
        loop {
            while let Some((_, segments)) = cells.peek() {
                let size: u64 = segments.iter().map(|segment| segment.length as u64).sum();
                if size > self.sizes.window {
                    large.extend(cells.next());
                    continue;
                }
                if uploads.len() >= RECOVERY_UPLOAD_CONCURRENCY
                    || on_the_way > 0 && on_the_way + size > self.sizes.window
                {
                    break;
                }
                let ((cell, epoch), segments) = cells.next().expect("it was looked at");
                let mut rows = BTreeMap::new();
                for segment in segments {
                    rows.extend(read_segment(&mut scratch, segment).await?);
                }
                let through = self.progress.as_ref();
                let through = through.and_then(|progress| progress.through(&cell, epoch));
                rows.retain(|txid, _| through.is_none_or(|through| *txid > through));
                if rows.is_empty() {
                    continue;
                }
                on_the_way += size;
                let upload = self
                    .manager
                    .upload_cell(cell, epoch, rows.into_iter().collect());
                uploads.push(async move { (size, upload.await) });
            }
            let next = uploads.next();
            let next = match &mut self.claim {
                Some((dead, beat)) => self.manager.under_claim(dead, beat, next).await?,
                None => next.await,
            };
            let Some((size, uploaded)) = next else { break };
            on_the_way -= size;
            crate::memory::large_buffers_freed(2 * size as usize);
            total.add(uploaded?);
            if let Some(progress) = &mut self.progress {
                for cell in total.cells.drain(..) {
                    progress.completed(&self.manager.bucket, cell).await;
                }
            }
            self.beat().await?;
        }
        drop(uploads);
        self.count += total.count;
        self.upload_ms += mono_ms().saturating_sub(started);
        // A cell that is larger than a window goes alone, a window at a time.
        let mut stranded = total.stranded;
        for ((cell, epoch), segments) in large {
            let (mut rows, mut held) = (Rows::new(), 0);
            for segment in segments {
                for (txid, bytes) in read_segment(&mut scratch, segment).await? {
                    held += bytes.len() as u64;
                    rows.insert((cell.clone(), epoch, txid), bytes);
                }
                if held >= self.sizes.window {
                    held = 0;
                    stranded.extend(self.upload(std::mem::take(&mut rows)).await?);
                }
            }
            stranded.extend(self.upload(rows).await?);
        }
        Ok(stranded)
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
        for range in bundle_reader::ranges(rows, self.sizes.window) {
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

    /// Keep the rows behind a hole.
    pub(super) fn wait_for_a_later_row(&mut self, stranded: Vec<Stranded>) {
        for stranded in stranded {
            for (txid, bytes) in stranded.rows {
                self.add(stranded.cell.clone(), stranded.epoch, txid, bytes);
            }
        }
        self.carried = self.held;
    }

    /// Fold the rows of the last session on this disk.
    pub(super) async fn take_own_disk(&mut self, disk: &own_disk::OwnDisk) -> anyhow::Result<()> {
        for cell in &disk.cells {
            for (txid, path) in &cell.files {
                let (path, filesystem) = (path.clone(), crate::asyncrt::fs());
                let bytes = crate::asyncrt::blocking(move || filesystem.read(&path)).await;
                let bytes = bytes.map_err(|error| anyhow!("{error}"))?;
                let bytes = bytes
                    .with_context(|| format!("read t{txid} of {} from the own disk", cell.cell))?;
                self.add(cell.cell.clone(), cell.epoch, *txid, bytes);
                if self.is_full() {
                    self.next_window().await?;
                }
                self.beat().await?;
            }
        }
        Ok(())
    }

    /// Fold every row that a follower returns, in the order of the sequences,
    /// which is the order in which each cell wrote them. The inner error says
    /// that the follower could not be read to its end.
    pub(super) async fn take_tail(
        &mut self,
        source: &mut TailSource,
    ) -> anyhow::Result<anyhow::Result<()>> {
        loop {
            let beat = self.claim.as_mut().map(|(_, beat)| beat);
            let rows = match source.next(self.manager, beat).await? {
                Ok(Some(rows)) => rows,
                Ok(None) => return Ok(Ok(())),
                Err(error) => return Ok(Err(error)),
            };
            // Parts that come from the own disk ask nobody.
            self.beat().await?;
            for entry in rows {
                self.add(entry.cell, entry.cell_epoch, entry.txid, entry.bytes);
                if self.is_full() {
                    self.next_window().await?;
                }
            }
        }
    }
}
