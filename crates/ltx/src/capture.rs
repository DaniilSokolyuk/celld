// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! How a capture reads the WAL and writes its file: in windows, and never the
//! whole transaction at once. One of 32 MB took its size in memory three times
//! over, as the WAL, as its pages and as the encoded file, and a few of them
//! together ended a container of 256 MiB.
//!
//! The pages have to be in the order of their numbers, and the WAL has them in the
//! order of the writes. So the first pass notes where the newest frame of each page
//! is, and the second one reads the pages again, in their order. In between the
//! WAL can start over: the read transaction of the capture does not prevent that
//! when SQLite had moved every frame into the database before it began. The second
//! pass therefore checks each frame against the checksums of the first one, and a
//! frame that differs ends the capture ([`WalPages::read`]).

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::Path;

use crate::codec::Decoder;
use crate::host::{HostFile, LtxHost};
use crate::replica_compactor::ScratchReader;
use crate::wal::{WalChain, WalError, WalReader};
use crate::{Error, Result, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE};

/// The most that one read of the WAL takes, and one write of the file.
const WINDOW: usize = 256 * 1024;

/// The newest frame of a page, with the checksum of the WAL before it and after it.
/// They cover its page number, its commit mark and its content.
#[derive(Clone, Copy)]
struct Frame {
    offset: i64,
    before: (u32, u32),
    after: (u32, u32),
}

/// The committed pages of a WAL, or of its end: [`WalReader::page_map`] with what
/// it takes to read the pages later.
pub(crate) struct WalPages {
    frames: HashMap<u32, Frame>,
    /// The end of the last frame above, or 0 when nothing is committed.
    pub(crate) end: i64,
    /// The size of the database in pages after the last commit, or 0.
    pub(crate) commit: u32,
    pub(crate) salts: (u32, u32),
    chain: WalChain,
    frame_size: usize,
    /// Where the scan had to end: the length of the file when it began, or `end` of
    /// [`WalPages::scan`]. It read nothing past it.
    pub(crate) file_len: u64,
    pub(crate) read_bytes: u64,
    /// The largest read.
    pub(crate) window_bytes: u64,
}

impl WalPages {
    /// Read the valid frames of the WAL, from its header or from `resume`, an offset
    /// with the salts that hold there. SQLite leaves old frames behind when it
    /// starts a WAL over, so the end is the first frame that does not continue the
    /// checksums, and the reads grow from one frame to a window: a small commit in
    /// front of a long old tail reads about twice its own size.
    ///
    /// No frame past `end` counts. The file can have valid ones there, with a commit
    /// mark, that SQLite does not know: see [`crate::wal::WalIndex`].
    pub(crate) fn scan(
        file: &mut HostFile,
        resume: Option<(i64, u32, u32)>,
        end: Option<u64>,
    ) -> io::Result<std::result::Result<Self, WalError>> {
        let file_len = file.file_len()?;
        if file_len < WAL_HEADER_SIZE as u64 {
            return Ok(Err(WalError::Eof));
        }
        let mut head = file.read_exact_at(0, WAL_HEADER_SIZE)?;
        let reader = match WalReader::new(&head) {
            Ok(reader) => reader,
            Err(error) => return Ok(Err(error)),
        };
        let frame_size = reader.page_size() as usize + WAL_FRAME_HEADER_SIZE;
        let mut read_bytes = head.len() as u64;
        let mut cursor = WAL_HEADER_SIZE as u64;
        let mut chain = reader.chain();
        if let Some((offset, salt1, salt2)) = resume {
            // The frame before `offset` has the checksum to go on from.
            let before = offset - frame_size as i64;
            if before >= WAL_HEADER_SIZE as i64 && offset as u64 <= file_len {
                head.extend(file.read_exact_at(before as u64, frame_size)?);
                read_bytes += frame_size as u64;
            }
            let base = before.max(WAL_HEADER_SIZE as i64);
            match WalReader::new_with_offset_over_tail(&head, base, offset, salt1, salt2) {
                Ok(reader) => chain = reader.chain(),
                Err(error) => return Ok(Err(error)),
            }
            cursor = offset as u64;
        }
        let salts = chain.salts();
        let file_len = end.map_or(file_len, |end| end.min(file_len));

        let mut found = Self {
            frames: HashMap::new(),
            end: 0,
            commit: 0,
            salts,
            chain,
            frame_size,
            file_len,
            read_bytes,
            window_bytes: 0,
        };
        // A transaction counts from its commit on. One that was rolled back can
        // leave valid frames behind the last commit.
        let mut open: HashMap<u32, Frame> = HashMap::new();
        let most = (WINDOW / frame_size).max(1) as u64;
        let mut wanted = 1;
        'wal: loop {
            let left = file_len.saturating_sub(cursor) / frame_size as u64;
            let count = left.min(wanted);
            if count == 0 {
                break;
            }
            let window = file.read_exact_at(cursor, count as usize * frame_size)?;
            found.read_bytes += window.len() as u64;
            found.window_bytes = found.window_bytes.max(window.len() as u64);
            for bytes in window.chunks_exact(frame_size) {
                let before = chain.sums();
                let Some((pgno, commit)) = chain.next(bytes) else {
                    break 'wal;
                };
                let frame = Frame {
                    offset: cursor as i64,
                    before,
                    after: chain.sums(),
                };
                open.insert(pgno, frame);
                if commit != 0 {
                    found.frames.extend(open.drain());
                    found.commit = commit;
                }
                cursor += frame_size as u64;
            }
            wanted = (wanted * 2).min(most);
        }

        // The database can have shrunk in between.
        let commit = found.commit;
        found.frames.retain(|&pgno, _| pgno <= commit);
        match found.frames.values().map(|frame| frame.offset).max() {
            Some(last) => found.end = last + frame_size as i64,
            None => found.commit = 0,
        }
        Ok(Ok(found))
    }

    pub(crate) fn contains(&self, pgno: u32) -> bool {
        self.frames.contains_key(&pgno)
    }

    pub(crate) fn numbers(&self) -> impl Iterator<Item = u32> + '_ {
        self.frames.keys().copied()
    }

    /// The page of the last committed frame, with its content. `None` when the WAL
    /// has changed since the scan.
    pub(crate) fn last(&self, file: &mut HostFile) -> io::Result<Option<(u32, Vec<u8>)>> {
        let offset = self.end - self.frame_size as i64;
        let Some((&pgno, _)) = (self.frames.iter()).find(|(_, frame)| frame.offset == offset)
        else {
            return Ok(Some((0, Vec::new())));
        };
        let run = self.read(file, &[pgno])?;
        Ok(run.map(|run| (pgno, run.page(0).to_vec())))
    }

    /// How many of `pgnos`, from the first on, lie behind each other in the WAL and
    /// fit in a window. Zero when the first one is not in the WAL.
    pub(crate) fn run(&self, pgnos: &[u32]) -> usize {
        let Some(first) = pgnos.first().and_then(|pgno| self.frames.get(pgno)) else {
            return 0;
        };
        let most = (WINDOW / self.frame_size).max(1);
        (pgnos.iter().take(most).enumerate())
            .take_while(|(index, pgno)| {
                let expected = first.offset + (index * self.frame_size) as i64;
                (self.frames.get(pgno)).is_some_and(|frame| frame.offset == expected)
            })
            .count()
    }

    /// Read a run of pages. `None` when one of them is no longer what the scan saw.
    pub(crate) fn read(&self, file: &mut HostFile, run: &[u32]) -> io::Result<Option<Run>> {
        let first = self.frames[&run[0]].offset as u64;
        let bytes = match file.read_exact_at(first, run.len() * self.frame_size) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error),
        };
        let same = run
            .iter()
            .zip(bytes.chunks_exact(self.frame_size))
            .all(|(pgno, bytes)| {
                let frame = self.frames[pgno];
                let mut chain = self.chain.from(frame.before);
                chain.next(bytes).is_some_and(|(found, _)| found == *pgno)
                    && chain.sums() == frame.after
            });
        Ok(same.then_some(Run {
            bytes,
            frame_size: self.frame_size,
        }))
    }
}

/// Pages that lie behind each other in the WAL.
pub(crate) struct Run {
    bytes: Vec<u8>,
    frame_size: usize,
}

impl Run {
    pub(crate) fn page(&self, index: usize) -> &[u8] {
        let frame = index * self.frame_size;
        &self.bytes[frame + WAL_FRAME_HEADER_SIZE..frame + self.frame_size]
    }
}

/// Whether the WAL has a frame with other salts than `known`, before the first one
/// with the last of them. No frame is checked: those of an overwritten transaction
/// count. Ported from `FrameSaltsUntil` (wal_reader.go:246-270) and its caller.
pub(crate) fn foreign_salts(
    file: &mut HostFile,
    known: &[(u32, u32)],
) -> io::Result<std::result::Result<bool, WalError>> {
    let file_len = file.file_len()?;
    if file_len < WAL_HEADER_SIZE as u64 {
        return Ok(Err(WalError::Eof));
    }
    let head = file.read_exact_at(0, WAL_HEADER_SIZE)?;
    let frame_size = match WalReader::new(&head) {
        Ok(reader) => reader.page_size() as usize + WAL_FRAME_HEADER_SIZE,
        Err(error) => return Ok(Err(error)),
    };
    let window = (WINDOW / frame_size).max(1) * frame_size;
    let mut offset = WAL_HEADER_SIZE as u64;
    while offset < file_len {
        let bytes = file.read_exact_at(offset, window.min((file_len - offset) as usize))?;
        offset += bytes.len() as u64;
        for frame in bytes.chunks(frame_size) {
            // The header of the last frame is enough.
            let Some(salts) = frame.get(..WAL_FRAME_HEADER_SIZE).map(WalChain::salts_of) else {
                break;
            };
            if !known.contains(&salts) {
                return Ok(Ok(true));
            }
            if Some(&salts) == known.last() {
                return Ok(Ok(false));
            }
        }
    }
    Ok(Ok(false))
}

/// Decode and verify an LTX file page by page, and hand each page to `page`. An error
/// of the disk stays [`Error::Io`]: the decoder takes one inside a page for a damaged
/// file, and that is a reason to give the file up.
pub(crate) fn decode(
    file: HostFile,
    mut page: impl FnMut(u32, &[u8]),
) -> Result<(crate::ltx::Header, crate::ltx::Trailer)> {
    struct Watched<'a> {
        inner: ScratchReader,
        failed: &'a mut Option<io::Error>,
    }
    impl Read for Watched<'_> {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            self.inner.read(bytes).inspect_err(|error| {
                // With its number.
                self.failed
                    .get_or_insert_with(|| match error.raw_os_error() {
                        Some(number) => io::Error::from_raw_os_error(number),
                        None => io::Error::new(error.kind(), error.to_string()),
                    });
            })
        }
    }

    let mut failed = None;
    let watched = Watched {
        inner: ScratchReader::new(file)?,
        failed: &mut failed,
    };
    let decoded = (|| {
        let mut decoder = Decoder::new(io::BufReader::with_capacity(WINDOW, watched));
        decoder.decode_header()?;
        let mut data = vec![0; decoder.header.page_size as usize];
        while let Some(header) = decoder.decode_page(&mut data)? {
            page(header.pgno, &data);
        }
        decoder.close()?;
        Ok((decoder.header, decoder.trailer))
    })();
    match failed {
        Some(error) => Err(error.into()),
        None => decoded.map_err(|error| match error {
            // The file ended too soon.
            Error::Io(_) => Error::LTXCorrupted,
            error => error,
        }),
    }
}

/// A file that takes the small writes of the encoder in windows.
pub(crate) struct CutFile {
    file: HostFile,
    waiting: Vec<u8>,
    written: u64,
    /// The time in the writes to the file, which the encoder does not see.
    write_us: u64,
}

impl CutFile {
    fn write_waiting(&mut self) -> io::Result<()> {
        let started = crate::host::telemetry_us();
        self.file.write_all(&self.waiting)?;
        self.write_us += crate::host::telemetry_us().saturating_sub(started);
        self.written += self.waiting.len() as u64;
        self.waiting.clear();
        Ok(())
    }
}

impl Write for CutFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if !self.waiting.is_empty() && self.waiting.len() + bytes.len() > WINDOW {
            self.write_waiting()?;
        }
        self.waiting.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.write_waiting()
    }
}

pub(crate) struct Written {
    pub(crate) size: u64,
    /// The writes and the rename.
    pub(crate) write_us: u64,
    pub(crate) fsync_us: u64,
}

/// Let `encode` fill `tmp_path`, sync it and give it its name. `None`, and no file,
/// when `encode` says that it cannot go on with what it began.
pub(crate) fn write_atomic(
    host: &LtxHost,
    tmp_path: &Path,
    final_path: &Path,
    encode: impl FnOnce(&mut CutFile) -> Result<bool>,
) -> Result<Option<Written>> {
    let result = (|| {
        let mut cut = CutFile {
            file: host.create(tmp_path)?,
            waiting: Vec::new(),
            written: 0,
            write_us: 0,
        };
        if !encode(&mut cut)? {
            return Ok::<_, Error>(None);
        }
        cut.flush()?;
        let started = crate::host::telemetry_us();
        cut.file.sync_all()?;
        let synced = crate::host::telemetry_us();
        let (size, write_us) = (cut.written, cut.write_us);
        drop(cut);
        host.rename(tmp_path, final_path)?;
        Ok(Some(Written {
            size,
            write_us: write_us + crate::host::telemetry_us().saturating_sub(synced),
            fsync_us: synced.saturating_sub(started),
        }))
    })();
    if !matches!(result, Ok(Some(_))) {
        let _ = host.remove_file(tmp_path);
    }
    result
}
