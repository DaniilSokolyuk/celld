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
    pgno: u32,
    /// Its place in the WAL, counted from the first frame.
    index: u32,
    before: (u32, u32),
    after: (u32, u32),
}

/// The committed pages of a WAL, or of its end: [`WalReader::page_map`] with what
/// it takes to read the pages later.
pub(crate) struct WalPages {
    /// By page number. A list, because a large transaction has a frame for each page, and
    /// a map of them needs three times the memory while it grows.
    frames: Vec<Frame>,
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
        moved: &dyn Fn(u64),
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
        let from = cursor;
        let salts = chain.salts();
        let file_len = end.map_or(file_len, |end| end.min(file_len));

        let mut found = Self {
            frames: Vec::new(),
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
        let mut committed = 0;
        let most = (WINDOW / frame_size).max(1) as u64;
        let mut wanted = 1;
        'wal: loop {
            let left = file_len.saturating_sub(cursor) / frame_size as u64;
            let count = left.min(wanted);
            if count == 0 {
                break;
            }
            if count == most && found.frames.len() + count as usize > found.frames.capacity() {
                // All at once, so that a long list is not there twice while it grows.
                found.frames.reserve_exact(left as usize);
            }
            let window = file.read_exact_at(cursor, count as usize * frame_size)?;
            found.read_bytes += window.len() as u64;
            found.window_bytes = found.window_bytes.max(window.len() as u64);
            for bytes in window.chunks_exact(frame_size) {
                let before = chain.sums();
                let Some((pgno, commit)) = chain.next(bytes) else {
                    break 'wal;
                };
                found.frames.push(Frame {
                    pgno,
                    index: ((cursor - WAL_HEADER_SIZE as u64) / frame_size as u64) as u32,
                    before,
                    after: chain.sums(),
                });
                if commit != 0 {
                    committed = found.frames.len();
                    found.commit = commit;
                }
                cursor += frame_size as u64;
            }
            moved(cursor - from);
            wanted = (wanted * 2).min(most);
        }

        found.frames.truncate(committed);
        // The database can have shrunk in between.
        let commit = found.commit;
        found.frames.retain(|frame| frame.pgno <= commit);
        // The newest frame of each page comes first, and stays.
        (found.frames).sort_unstable_by_key(|frame| (frame.pgno, std::cmp::Reverse(frame.index)));
        found.frames.dedup_by_key(|frame| frame.pgno);
        match found.frames.iter().map(|frame| frame.index).max() {
            Some(last) => found.end = found.offset(last) + frame_size as i64,
            None => found.commit = 0,
        }
        Ok(Ok(found))
    }

    fn offset(&self, index: u32) -> i64 {
        WAL_HEADER_SIZE as i64 + i64::from(index) * self.frame_size as i64
    }

    /// The frames from this page on, or none when the page is not in the WAL.
    fn from(&self, pgno: u32) -> &[Frame] {
        match self.frames.binary_search_by_key(&pgno, |frame| frame.pgno) {
            Ok(at) => &self.frames[at..],
            Err(_) => &[],
        }
    }

    pub(crate) fn contains(&self, pgno: u32) -> bool {
        !self.from(pgno).is_empty()
    }

    /// The numbers of the pages, which ascend.
    pub(crate) fn numbers(&self) -> impl Iterator<Item = u32> + '_ {
        self.frames.iter().map(|frame| frame.pgno)
    }

    /// The page of the last committed frame, with its content. `None` when the WAL
    /// has changed since the scan.
    pub(crate) fn last(&self, file: &mut HostFile) -> io::Result<Option<(u32, Vec<u8>)>> {
        let offset = self.end - self.frame_size as i64;
        let mut frames = self.frames.iter();
        let Some(&Frame { pgno, .. }) = frames.find(|frame| self.offset(frame.index) == offset)
        else {
            return Ok(Some((0, Vec::new())));
        };
        let run = self.read(file, &[pgno])?;
        Ok(run.map(|run| (pgno, run.page(0).to_vec())))
    }

    /// How many of `pgnos`, which ascend, lie behind each other in the WAL from the first on and
    /// fit in a window. Zero when the first one is not in the WAL.
    pub(crate) fn run(&self, pgnos: &[u32]) -> usize {
        let frames = pgnos.first().map_or(&[][..], |&pgno| self.from(pgno));
        let most = (WINDOW / self.frame_size).max(1);
        // Both ascend, so the next page has the next frame here, or none.
        (pgnos.iter().zip(frames).take(most).enumerate())
            .take_while(|(place, (pgno, frame))| {
                frame.pgno == **pgno && frame.index == frames[0].index + *place as u32
            })
            .count()
    }

    /// Read a run of pages. `None` when one of them is no longer what the scan saw.
    pub(crate) fn read(&self, file: &mut HostFile, run: &[u32]) -> io::Result<Option<Run>> {
        let frames = self.from(run[0]);
        let first = self.offset(frames[0].index) as u64;
        let bytes = match file.read_exact_at(first, run.len() * self.frame_size) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error),
        };
        let same = run
            .iter()
            .zip(frames)
            .zip(bytes.chunks_exact(self.frame_size))
            .all(|((pgno, frame), bytes)| {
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
pub(crate) struct CutFile<'a> {
    file: HostFile,
    /// Hears how much is written.
    moved: &'a dyn Fn(u64),
    waiting: Vec<u8>,
    written: u64,
    /// The time in the writes to the file, which the encoder does not see.
    write_us: u64,
}

impl CutFile<'_> {
    fn write_waiting(&mut self) -> io::Result<()> {
        let started = crate::host::telemetry_us();
        self.file.write_all(&self.waiting)?;
        self.write_us += crate::host::telemetry_us().saturating_sub(started);
        self.written += self.waiting.len() as u64;
        (self.moved)(self.written);
        self.waiting.clear();
        Ok(())
    }
}

impl Write for CutFile<'_> {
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
    moved: &dyn Fn(u64),
    encode: impl FnOnce(&mut CutFile<'_>) -> Result<bool>,
) -> Result<Option<Written>> {
    let result = (|| {
        let mut cut = CutFile {
            file: host.create(tmp_path)?,
            moved,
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
