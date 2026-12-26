// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What a follower holds of one log fragment: which rows lie where on its disk,
//! and never the rows themselves.
//!
//! After an outage of the store a fragment is everything that was written in it,
//! and can be larger than the memory of the node. A scan reads one file at a time
//! and proves which rows are readable. A tail then reads only the pieces that it
//! returns.

use super::*;
use std::hash::Hasher;

/// The rows in one part of a tail, in bytes. One row can be larger, and is then
/// a part of its own.
pub(super) const TAIL_PART_BYTES: usize = 4 << 20;

/// The length of what stands before the entries of a committed batch.
const BATCH_HEADER_LEN: usize = 4 + 4 * 8 + 4;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Batch,
    /// The two layouts from before the committed batch. They have no checksum.
    Entry,
    Entries,
}

/// Consecutive rows in one file, at most a part of a tail unless it is one row.
#[derive(Clone, Copy)]
struct Piece {
    first: u64,
    last: u64,
    /// The range in the name of the file.
    file: (u64, u64),
    kind: Kind,
    offset: u64,
    len: u64,
    /// Of the bytes that the scan proved, so that a later read can tell damage.
    check: u64,
}

impl Piece {
    fn path(&self, dir: &Path) -> PathBuf {
        let (first, last) = self.file;
        dir.join(match self.kind {
            Kind::Batch => format!("{first}-{last}.batch"),
            Kind::Entry => format!("{first}.entry"),
            Kind::Entries => format!("{first}-{last}.entries"),
        })
    }
}

/// Did a read fail for want of something that this process or its host can have
/// again in a moment, a descriptor or memory? That says nothing about the file.
/// Taken for damage, it makes a fragment incomplete that is whole, and a recovery
/// then records a loss and lets the last copy go.
pub(super) fn is_short_of_resources(error: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    // The standard library has no errno when it finds no room for the bytes itself.
    let kinds = [
        ErrorKind::OutOfMemory,
        ErrorKind::WouldBlock,
        ErrorKind::Interrupted,
    ];
    kinds.contains(&error.kind())
        || matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

/// What of a fragment a read was for. Each has a time of its own, because the
/// rows can be readable while the state is not.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Part {
    State,
    Rows,
}

fn check(bytes: &[u8]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hasher.write(bytes);
    hasher.finish()
}

/// The sequence and the encoded bytes of the next entry.
fn next_entry<'a>(buf: &mut &'a [u8]) -> anyhow::Result<(u64, &'a [u8])> {
    let start = *buf;
    if take(buf, 4, "entry magic")? != ENTRY_MAGIC {
        return Err(anyhow!("log wire: bad entry magic"));
    }
    let seq = take_u64(buf, "entry seq")?;
    let cell = take_u16(buf, "entry cell")? as usize;
    std::str::from_utf8(take(buf, cell, "entry cell")?)
        .map_err(|_| anyhow!("log wire: entry cell not utf-8"))?;
    take(buf, 16, "entry position")?;
    let len = take_u32(buf, "entry len")? as usize;
    take(buf, len, "entry bytes")?;
    Ok((seq, &start[..start.len() - buf.len()]))
}

/// Split consecutive entries into pieces. The error says why the rows end before
/// the bytes do; the pieces before it are good.
fn split(
    bytes: &[u8],
    offset: usize,
    file: (u64, u64),
    kind: Kind,
    piece_bytes: usize,
) -> (Vec<Piece>, anyhow::Result<()>) {
    let mut pieces: Vec<Piece> = Vec::new();
    let mut rest = bytes;
    // The piece that still grows: its start, and its first and last row.
    let mut open: Option<(usize, u64, u64)> = None;
    let mut close = |start: usize, end: usize, first, last| {
        pieces.push(Piece {
            first,
            last,
            file,
            kind,
            offset: (offset + start) as u64,
            len: (end - start) as u64,
            check: check(&bytes[start..end]),
        });
    };
    let result = loop {
        let at = bytes.len() - rest.len();
        if rest.is_empty() {
            break Ok(());
        }
        let (seq, raw) = match next_entry(&mut rest) {
            Ok(entry) => entry,
            Err(error) => {
                if let Some((start, first, last)) = open.take() {
                    close(start, at, first, last);
                }
                break Err(error);
            }
        };
        open = Some(match open {
            None => (at, seq, seq),
            Some((start, first, last)) if last.checked_add(1) != Some(seq) => {
                close(start, at, first, last);
                open = None;
                break Err(anyhow!("the entries are not contiguous"));
            }
            Some((start, first, last)) if at + raw.len() - start > piece_bytes => {
                close(start, at, first, last);
                (at, seq, seq)
            }
            Some((start, first, _)) => (start, first, seq),
        });
    };
    if let Some((start, first, last)) = open {
        close(start, bytes.len(), first, last);
    }
    (pieces, result)
}

/// One committed batch file whose checksum and range hold.
struct Batch {
    state: FollowerState,
    first: u64,
    last: u64,
    pieces: Vec<Piece>,
}

fn read_batch(bytes: &[u8], named: (u64, u64), piece_bytes: usize) -> anyhow::Result<Batch> {
    use sha2::Digest as _;

    let payload_len = bytes
        .len()
        .checked_sub(COMMITTED_BATCH_DIGEST_LEN)
        .ok_or_else(|| anyhow!("follower batch is shorter than its digest"))?;
    let (payload, stored_digest) = bytes.split_at(payload_len);
    let actual_digest = sha2::Sha256::digest(payload);
    if actual_digest.as_slice() != stored_digest {
        anyhow::bail!("follower batch digest mismatch");
    }
    let mut buf = payload;
    if take(&mut buf, 4, "follower batch magic")? != COMMITTED_BATCH_MAGIC {
        anyhow::bail!("bad follower batch magic");
    }
    let state = FollowerState {
        fragment_epoch: take_u64(&mut buf, "follower batch epoch")?,
        base: take_u64(&mut buf, "follower batch base")?,
        end: take_u64(&mut buf, "follower batch end")?,
        sealed_to: take_u64(&mut buf, "follower batch seal")?,
        proven: false,
    };
    let count = u64::from(take_u32(&mut buf, "follower batch")?);
    let (pieces, result) = split(buf, BATCH_HEADER_LEN, named, Kind::Batch, piece_bytes);
    result?;
    let (Some(first), Some(last)) = (
        pieces.first().map(|piece| piece.first),
        pieces.last().map(|piece| piece.last),
    ) else {
        anyhow::bail!("follower batch has no entries");
    };
    anyhow::ensure!(
        last - first + 1 == count,
        "follower batch does not hold its number of entries"
    );
    if state.fragment_epoch == 0 || state.base > state.end || state.end != last {
        anyhow::bail!("follower batch state does not cover its entries");
    }
    if first <= state.base {
        anyhow::bail!("follower batch starts at or below its base");
    }
    anyhow::ensure!(
        (first, last) == named,
        "follower batch filename does not match its committed range"
    );
    Ok(Batch {
        state,
        first,
        last,
        pieces,
    })
}

/// The encoded entries of one file, whose name says its layout, or why it cannot
/// be read whole.
pub(super) fn entries_of<'a>(path: &Path, bytes: &'a [u8]) -> anyhow::Result<Vec<&'a [u8]>> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    let mut rest = match follower_batch_range(name, ".batch") {
        Some(named) => {
            read_batch(bytes, named, usize::MAX)?;
            &bytes[BATCH_HEADER_LEN..bytes.len() - COMMITTED_BATCH_DIGEST_LEN]
        }
        None => bytes,
    };
    let mut entries = Vec::new();
    while !rest.is_empty() {
        entries.push(next_entry(&mut rest)?.1);
    }
    Ok(entries)
}

/// One reading of the directory of a leader.
struct Scan {
    batches: Vec<Batch>,
    /// Batches that cannot be read. After a restart one can be a write that was
    /// never acknowledged, so the coverage of the others decides.
    unreadable_ranges: Vec<(u64, u64)>,
    unknown_unreadable_range: bool,
    old_pieces: Vec<Piece>,
    /// Rows of the old layouts that cannot be read.
    torn: Vec<(u64, u64)>,
    /// The directory is absent, or a file of an old layout has no valid name.
    unknown: bool,
}

impl Scan {
    fn recovery_gap(&self, state: FollowerState) -> Option<DiskRecoveryGap> {
        if state.fragment_epoch == 0 {
            return None;
        }
        if self.unknown_unreadable_range {
            return Some(DiskRecoveryGap {
                fragment_epoch: state.fragment_epoch,
                suspect_end: SuspectEnd::Unknown,
            });
        }
        let suspect_end = self
            .batches
            .iter()
            .filter(|batch| batch.state.fragment_epoch == state.fragment_epoch)
            .map(|batch| batch.state.end)
            .chain(self.unreadable_ranges.iter().map(|(_, last)| *last))
            .max()
            .filter(|end| *end > state.end)?;
        Some(DiskRecoveryGap {
            fragment_epoch: state.fragment_epoch,
            suspect_end: SuspectEnd::Known(suspect_end),
        })
    }

    /// Recover the newest checksum-valid state whose live suffix is complete.
    /// The durable state file proves its prefix. A later batch can advance the
    /// base past a missing prefix because its `base` is a bucket watermark;
    /// every sequence above that base must still be present without a gap.
    fn recover_state(&self, seed: FollowerState) -> FollowerState {
        if seed.fragment_epoch == 0 {
            return seed;
        }
        let of_epoch = || {
            self.batches
                .iter()
                .filter(|batch| batch.state.fragment_epoch == seed.fragment_epoch)
        };
        let mut candidates: Vec<FollowerState> = of_epoch()
            .map(|batch| batch.state)
            .filter(|state| state.end > seed.end)
            .collect();
        candidates.sort_by_key(|state| std::cmp::Reverse(state.end));
        for candidate in candidates {
            let mut covered = seed.end.max(candidate.base);
            for batch in of_epoch() {
                if batch.last <= covered {
                    continue;
                }
                if batch.first > covered.saturating_add(1) {
                    break;
                }
                covered = covered.max(batch.last);
            }
            if covered >= candidate.end {
                return FollowerState {
                    fragment_epoch: seed.fragment_epoch,
                    base: seed.base.max(candidate.base),
                    end: candidate.end,
                    sealed_to: seed.sealed_to.max(candidate.sealed_to),
                    proven: false,
                };
            }
        }
        seed
    }

    fn into_fragment(self, state: FollowerState) -> Fragment {
        let mut pieces = self.old_pieces;
        for batch in self.batches {
            if batch.state.fragment_epoch == state.fragment_epoch {
                pieces.extend(batch.pieces);
            }
        }
        pieces.sort_by_key(|piece| (piece.first, piece.last));
        pieces.shrink_to_fit();
        Fragment {
            epoch: state.fragment_epoch,
            end: state.end,
            pieces,
            torn: self.torn,
            unknown: self.unknown || self.unknown_unreadable_range,
        }
    }
}

/// The readable rows of one fragment, about 70 bytes for each file.
pub(super) struct Fragment {
    epoch: u64,
    /// The end of the fragment when its directory was read.
    end: u64,
    /// By first row. Two pieces can hold the same row: a torn batch leaves its
    /// file, and the retransmission commits again under other boundaries. One
    /// sequence is one set of bytes, because the leader assigns it once for each
    /// epoch and adoption clears the files of an old epoch.
    pieces: Vec<Piece>,
    torn: Vec<(u64, u64)>,
    unknown: bool,
}

impl Fragment {
    /// Whether every row of `(base, end]` is readable.
    fn covers(&self, base: u64, end: u64) -> bool {
        if self.unknown
            || self
                .torn
                .iter()
                .any(|(first, last)| *first <= end && *last > base)
        {
            return false;
        }
        let mut covered = base;
        for piece in &self.pieces {
            if covered >= end || piece.first > covered.saturating_add(1) {
                break;
            }
            covered = covered.max(piece.last);
        }
        covered >= end
    }
}

/// What a read of a fragment returned.
struct Taken {
    count: u32,
    through: u64,
    more: bool,
}

impl FollowerStore {
    /// A read for `leader` failed. Has it failed for the whole grace, whenever
    /// somebody asked? A disk can answer again in a moment, so until then the
    /// failure is an error and says nothing about the rows. A disk that stays
    /// broken must not hold up a recovery for ever.
    pub(super) fn gives_up_on_disk(
        &self,
        leader: &str,
        part: Part,
        error: &(impl std::fmt::Display + ?Sized),
    ) -> bool {
        let now = mono_ms();
        let key = (leader.to_string(), part);
        let since = *self.unreadable.lock().unwrap().entry(key).or_insert(now);
        let gives_up = now.saturating_sub(since) >= self.disk_grace_ms.load(Ordering::SeqCst);
        warn!(leader, %error, gives_up, "the disk does not give the log of another node");
        gives_up
    }

    pub(super) fn is_readable(&self, leader: &str, part: Part) {
        let key = (leader.to_string(), part);
        self.unreadable.lock().unwrap().remove(&key);
    }

    /// Read the directory of `leader`, one file at a time. `known` holds pieces
    /// that this process has proved before, whose files are not read again.
    ///
    /// A large log takes minutes on a small node, and the thread serves other
    /// requests: the health check is one of them.
    fn scan(&self, leader: &str, known: Option<&Fragment>) -> anyhow::Result<Scan> {
        crate::asyncrt::in_place(|| self.scan_here(leader, known))
    }

    fn scan_here(&self, leader: &str, known: Option<&Fragment>) -> anyhow::Result<Scan> {
        let mut scan = Scan {
            batches: Vec::new(),
            unreadable_ranges: Vec::new(),
            unknown_unreadable_range: false,
            old_pieces: Vec::new(),
            torn: Vec::new(),
            unknown: false,
        };
        let read = match self.filesystem.read_dir(&self.dir(leader)) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                scan.unknown = true;
                return Ok(scan);
            }
            // A failed observation is retryable, not evidence of a damaged
            // batch. Caching it as an unknown gap would reject healthy tails
            // for the rest of the epoch and could declare a false loss.
            Err(error) => {
                if is_short_of_resources(&error)
                    || !self.gives_up_on_disk(leader, Part::Rows, &error)
                {
                    return Err(error.into());
                }
                scan.unknown = true;
                scan.unknown_unreadable_range = true;
                return Ok(scan);
            }
        };
        let mut failed = false;
        let mut seen: HashMap<(u64, u64), Vec<Piece>> = HashMap::new();
        for piece in known.into_iter().flat_map(|known| &known.pieces) {
            if piece.kind == Kind::Batch {
                seen.entry(piece.file).or_default().push(*piece);
            }
        }
        for item in read {
            let extension = item.path.extension().and_then(|suffix| suffix.to_str());
            let kind = match extension {
                Some("batch") => Kind::Batch,
                Some("entry") => Kind::Entry,
                Some("entries") => Kind::Entries,
                _ => continue,
            };
            let name = item.file_name.to_str();
            let named = match kind {
                Kind::Batch => name.and_then(|name| follower_batch_range(name, ".batch")),
                Kind::Entries => name.and_then(|name| follower_batch_range(name, ".entries")),
                Kind::Entry => name
                    .and_then(|name| name.strip_suffix(".entry")?.parse().ok())
                    .map(|seq| (seq, seq)),
            };
            let path = item.path.display();
            let Some(named) = named.filter(|(first, last)| first <= last) else {
                match kind {
                    Kind::Batch => scan.unknown_unreadable_range = true,
                    Kind::Entry | Kind::Entries => scan.unknown = true,
                }
                warn!(leader, %path, "the name of a follower file is not a valid range");
                continue;
            };
            if let Some(pieces) = seen.remove(&named).filter(|_| kind == Kind::Batch) {
                let epoch = known.map_or(0, |known| known.epoch);
                scan.batches.push(Batch {
                    state: FollowerState {
                        fragment_epoch: epoch,
                        end: named.1,
                        ..Default::default()
                    },
                    first: named.0,
                    last: named.1,
                    pieces,
                });
                continue;
            }
            let bytes = match self.filesystem.read(&item.path) {
                Err(error) if is_short_of_resources(&error) => return Err(error.into()),
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    if !self.gives_up_on_disk(leader, Part::Rows, &error) {
                        return Err(error.into());
                    }
                    // From now on this is damage, and the other files count.
                    failed = true;
                    Err(error)
                }
                bytes => bytes,
            };
            crate::memory::large_buffers_freed(bytes.as_ref().map_or(0, Vec::len));
            crate::memory::drop_file_cache(&item.path);
            if kind == Kind::Batch {
                match bytes
                    .map_err(anyhow::Error::from)
                    .and_then(|bytes| read_batch(&bytes, named, self.part_bytes))
                {
                    Ok(batch) => scan.batches.push(batch),
                    Err(error) => {
                        scan.unreadable_ranges.push(named);
                        warn!(leader, %path, %error, "invalid committed follower batch ignored");
                    }
                }
                continue;
            }
            let bytes = match bytes {
                Ok(bytes) => bytes,
                Err(error) => {
                    scan.torn.push(named);
                    warn!(leader, %path, %error, "a follower file could not be read");
                    continue;
                }
            };
            let (pieces, result) = split(&bytes, 0, named, kind, self.part_bytes);
            let first = pieces.first().map(|piece| piece.first);
            let next = pieces.last().map_or(named.0, |piece| piece.last + 1);
            if kind == Kind::Entry && first.is_some_and(|first| first != named.0) {
                scan.torn.push(named);
                warn!(leader, %path, "a follower entry is not the one of its name");
                continue;
            }
            if let Err(error) = result {
                scan.torn.push((next, next));
                warn!(leader, %path, %error, "a follower file ends in a torn entry");
            }
            scan.old_pieces.extend(pieces);
        }
        if !failed {
            self.is_readable(leader, Part::Rows);
        }
        scan.batches.sort_by_key(|batch| batch.first);
        Ok(scan)
    }

    /// The state of a fragment that this process has not touched yet.
    pub(super) fn recover_from_disk(
        &self,
        leader: &str,
        seed: FollowerState,
    ) -> anyhow::Result<LoadedFollowerState> {
        // Use one directory observation for both recovery and its evidence.
        // A second scan could lose the invalid or later file that explains why
        // recovery stopped, then certify the shortened state as complete.
        let scan = self.scan(leader, None)?;
        let (state, disk_recovery_gap) = if seed.proven && seed.sealed_to >= seed.fragment_epoch {
            (seed, None)
        } else {
            let state = scan.recover_state(seed);
            (state, scan.recovery_gap(state))
        };
        self.remember(leader, scan.into_fragment(state));
        Ok(LoadedFollowerState {
            state,
            disk_recovery_gap,
        })
    }

    fn remember(&self, leader: &str, fragment: Fragment) -> Arc<Fragment> {
        let fragment = Arc::new(fragment);
        self.fragments
            .lock()
            .unwrap()
            .insert(leader.to_string(), fragment.clone());
        fragment
    }

    /// Read and prove the whole fragment again, and answer whether every row of
    /// `(base, end]` is readable. A seal does this, except right after `load`
    /// has done it.
    pub(super) fn prove(
        &self,
        leader: &str,
        state: FollowerState,
        just_read: bool,
    ) -> anyhow::Result<bool> {
        let known = self.fragments.lock().unwrap().get(leader).cloned();
        let fragment = match known.filter(|known| just_read && known.epoch == state.fragment_epoch)
        {
            Some(fragment) => fragment,
            None => {
                let scan = self.scan(leader, None)?;
                self.remember(leader, scan.into_fragment(state))
            }
        };
        Ok(self.recovered_disk_range_complete(leader) && fragment.covers(state.base, state.end))
    }

    /// The fragment as it is on the disk, at least up to `end`. A leader that
    /// lives appends between two parts of a tail, and its files never change, so
    /// only a tail that begins reads the directory again.
    fn fragment(
        &self,
        leader: &str,
        state: FollowerState,
        end: Option<u64>,
    ) -> anyhow::Result<Arc<Fragment>> {
        let known = self.fragments.lock().unwrap().get(leader).cloned();
        let known = known.filter(|known| known.epoch == state.fragment_epoch);
        if let Some(known) = &known {
            if end.is_some_and(|end| end <= known.end) {
                return Ok(known.clone());
            }
        }
        let scan = self.scan(leader, known.as_deref())?;
        Ok(self.remember(leader, scan.into_fragment(state)))
    }

    /// Append the encoded entries after `after` to `out`, each row once, until
    /// they are more than `max` bytes. The first one always fits.
    fn take_rows(
        &self,
        leader: &str,
        fragment: &Fragment,
        after: u64,
        max: usize,
        out: &mut Vec<u8>,
    ) -> anyhow::Result<Taken> {
        let dir = self.dir(leader);
        let start = out.len();
        let mut taken = Taken {
            count: 0,
            through: after,
            more: false,
        };
        for piece in &fragment.pieces {
            if piece.last <= taken.through {
                continue;
            }
            if taken.count > 0 && out.len() - start + piece.len as usize > max {
                taken.more = true;
                return Ok(taken);
            }
            let path = piece.path(&dir);
            let bytes = self
                .filesystem
                .open(&path)
                .and_then(|mut file| file.read_exact_at(piece.offset, piece.len as usize))?;
            crate::memory::drop_file_cache(&path);
            anyhow::ensure!(
                check(&bytes) == piece.check,
                "a follower file changed after it was proved"
            );
            let mut rest = bytes.as_slice();
            while !rest.is_empty() {
                let (seq, raw) = next_entry(&mut rest)?;
                if seq > taken.through {
                    out.extend_from_slice(raw);
                    taken.count += 1;
                    taken.through = seq;
                }
            }
        }
        Ok(taken)
    }

    /// Answer with one part of a tail. The range and the rows are read while append, seal, adoption, and GC cannot change the fragment,
    /// so they describe one state of the follower.
    ///
    /// Entries above the end are unacknowledged debris of a crash: including or
    /// losing one is free. A row above the base and at or below the end that
    /// cannot be read would be the only local copy of an acknowledged one, so it
    /// makes the range incomplete.
    pub async fn answer_tail(&self, req: &TailReq) -> anyhow::Result<Vec<u8>> {
        let leader = &req.leader;
        let guard = self.guard(leader);
        let _held = guard.lock().await;
        let state = self.load_to_answer(leader)?.unwrap_or_default();
        let fragment = self.fragment(leader, state, req.end)?;
        let end = req.end.map_or(state.end, |end| end.min(state.end));
        let base = state.base.min(end);
        let range = TailRange {
            fragment_epoch: state.fragment_epoch,
            base,
            end,
            complete: self.recovered_disk_range_complete(leader) && fragment.covers(base, end),
        };
        let after = req.after.max(state.base);
        let max = req.max_bytes.min(self.part_bytes as u64) as usize;
        let mut out = Vec::new();
        out.extend_from_slice(TAIL_PART_MAGIC);
        out.extend_from_slice(&range.fragment_epoch.to_le_bytes());
        out.extend_from_slice(&range.base.to_le_bytes());
        out.extend_from_slice(&range.end.to_le_bytes());
        out.push(u8::from(range.complete));
        // What the rows decide stands before them.
        let decided = out.len();
        out.extend_from_slice(&[0; 9]);
        let count = out.len();
        out.extend_from_slice(&[0; 4]);
        let expected: u64 = fragment
            .pieces
            .iter()
            .filter(|piece| piece.last > after)
            .map(|piece| piece.len)
            .sum();
        out.reserve_exact(expected.min(max as u64) as usize);
        let taken = self
            .take_rows(leader, &fragment, after, max, &mut out)
            .inspect_err(|_| {
                // The next seal reads the disk again and finds the damage.
                self.fragments.lock().unwrap().remove(leader);
            })?;
        out[decided..decided + 8].copy_from_slice(&taken.through.to_le_bytes());
        out[decided + 8] = u8::from(taken.more);
        out[count..count + 4].copy_from_slice(&taken.count.to_le_bytes());
        // The pieces, and soon the answer.
        crate::memory::large_buffers_freed(2 * out.len());
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::is_short_of_resources;
    use std::io::{Error, ErrorKind};

    #[test]
    fn a_process_without_memory_says_nothing_of_its_disk() {
        // As `std::fs::read` does it.
        let no_room = Vec::<u8>::new().try_reserve_exact(isize::MAX as usize);
        let no_room = Error::from(no_room.unwrap_err());
        assert_eq!(no_room.raw_os_error(), None);
        assert!(is_short_of_resources(&no_room));

        use libc::{EAGAIN, EINTR, EMFILE, ENFILE, ENOMEM};
        for errno in [EAGAIN, EINTR, EMFILE, ENFILE, ENOMEM] {
            assert!(is_short_of_resources(&Error::from_raw_os_error(errno)));
        }
        for damage in [
            Error::from_raw_os_error(libc::EIO),
            Error::from(ErrorKind::UnexpectedEof),
            Error::from(ErrorKind::NotFound),
        ] {
            assert!(!is_short_of_resources(&damage), "{damage}");
        }
    }
}
