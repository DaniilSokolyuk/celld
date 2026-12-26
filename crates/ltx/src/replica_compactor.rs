//! Additive LTX compaction through a [`ReplicaClient`].
//!
//! This module ports the storage-independent part of Litestream v0.5.16's
//! `Compactor`. It creates a destination object but never deletes a source.

use crate::client::ReplicaClient;
use crate::compaction_level::SNAPSHOT_LEVEL;
use crate::compactor::Compactor;
use crate::error::{Error, Result};
use crate::ltx::{FileInfo, HEADER_FLAG_NO_CHECKSUM};
use crate::ltx_file_path;
use crate::LtxHost;
use crate::UploadFile;
use crate::TXID;
use std::io::{BufReader, BufWriter, Cursor, Read, Write};
use std::path::Path;
use std::path::PathBuf;

/// The immutable object and source volume from one compaction attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionOutput {
    /// The published destination object.
    pub info: FileInfo,
    /// The number of source objects in the merge.
    pub input_files: usize,
    /// The sum of the source object sizes.
    pub input_bytes: u64,
    /// The number of source objects read from the local LTX directory.
    pub local_input_files: usize,
}

/// Destination coverage proved by the same attempt that selects its output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionResult {
    pub covered_txid: TXID,
    pub output: Option<CompactionOutput>,
    /// The last destination object that this attempt listed or published. The
    /// next attempt can start its listing there.
    pub destination_tail: Option<DestinationTail>,
    /// The time of the first source that is left, if the output ended because its own time
    /// was over: milliseconds since 1970, or 0 for a source that is read from the disk.
    pub left_from_ms: Option<i64>,
}

/// The last object of a destination level whose prefix is already verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DestinationTail {
    pub min_txid: TXID,
    pub max_txid: TXID,
}

impl From<&FileInfo> for DestinationTail {
    fn from(file: &FileInfo) -> Self {
        Self {
            min_txid: file.min_txid,
            max_txid: file.max_txid,
        }
    }
}

/// Compacts LTX objects between two adjacent replica levels.
pub struct ReplicaCompactor<'a, C> {
    client: &'a C,
    verify: bool,
    max_files: usize,
    max_input_bytes: u64,
    /// The epoch's first txid. An epoch that continues a chain it paged in
    /// starts at its cut, not at 1, so an empty destination level continues
    /// from here rather than from the first txid that never existed here.
    base: TXID,
    destination_tail: Option<DestinationTail>,
    local_path: Option<PathBuf>,
    max_span_ms: Option<i64>,
    host: LtxHost,
}

impl<'a, C: ReplicaClient> ReplicaCompactor<'a, C> {
    pub fn new(client: &'a C) -> Self {
        Self {
            client,
            verify: false,
            max_files: usize::MAX,
            max_input_bytes: u64::MAX,
            base: TXID(1),
            destination_tail: None,
            local_path: None,
            max_span_ms: None,
            host: LtxHost::default(),
        }
    }

    /// The txid the epoch's chain starts at (see the `base` field).
    pub fn with_base(mut self, base: TXID) -> Self {
        self.base = base;
        self
    }

    /// Starts the destination listings at the tail that an earlier attempt
    /// reported for the same level and base, instead of at the level's first
    /// object. A retained level only grows, so listing all of it on every
    /// attempt costs the square of its length.
    ///
    /// The tail is a hint. An attempt that does not find exactly this object
    /// reads the complete level. A matching tail stands for the verified
    /// prefix below it, so damage below the tail stays unseen until an attempt
    /// without a hint.
    pub fn with_destination_tail(mut self, tail: Option<DestinationTail>) -> Self {
        self.destination_tail = tail;
        self
    }

    /// Checks destination continuity again after publication. Every attempt
    /// checks the existing destination before it selects a source. Both checks
    /// start at the destination tail when the attempt has one.
    pub fn with_verification(mut self, verify: bool) -> Self {
        self.verify = verify;
        self
    }

    /// Limits the source count and buffered input bytes. An indivisible source
    /// above the byte budget compacts alone through scratch files.
    pub fn with_limits(mut self, max_files: usize, max_input_bytes: u64) -> Self {
        self.max_files = max_files;
        self.max_input_bytes = max_input_bytes;
        self
    }

    /// Uses the local LTX directory before it reads an object from the replica.
    pub fn with_local_path(mut self, path: impl AsRef<Path>) -> Self {
        self.local_path = Some(path.as_ref().to_path_buf());
        self
    }

    /// One output holds at most the transactions of this many milliseconds. A restore can
    /// go to the end of an object, and not into it. A source that is read from the disk
    /// for its size is an output of its own then.
    pub fn with_max_span(mut self, max_span_ms: Option<i64>) -> Self {
        self.max_span_ms = max_span_ms;
        self
    }

    /// Uses an injected clock and executor host.
    pub fn with_host(mut self, host: LtxHost) -> Self {
        self.host = host;
        self
    }

    /// Compacts one new object prefix from `destination_level - 1`.
    ///
    /// The method returns `Ok(None)` when the destination already covers every
    /// available source object. It publishes one immutable destination object
    /// and leaves every source object intact.
    pub async fn compact(&self, destination_level: i32) -> Result<Option<CompactionOutput>> {
        Ok(self.compact_with_progress(destination_level).await?.output)
    }

    /// Returns the proved destination bound even when no source is available.
    /// An empty listing does not prove coverage of a concurrently durable tail.
    pub async fn compact_with_progress(&self, destination_level: i32) -> Result<CompactionResult> {
        match self.compact_once(destination_level, true).await {
            // The folds let a node delete its local files, so a disk that is full
            // must not stop them.
            Err(Error::Io(error)) if no_room(&error) => {
                self.compact_once(destination_level, false).await
            }
            result => result,
        }
    }

    /// `on_disk` lets large sources and a large merge be files.
    async fn compact_once(
        &self,
        destination_level: i32,
        on_disk: bool,
    ) -> Result<CompactionResult> {
        if !(1..SNAPSHOT_LEVEL).contains(&destination_level) {
            return Err(invalid("the destination compaction level is invalid"));
        }
        if self.max_files == 0 || self.max_input_bytes == 0 {
            return Err(invalid("the compaction limits must be positive"));
        }

        let destination = self
            .verified_files(destination_level, self.destination_tail)
            .await?;
        // The listing is contiguous, so its last object has the highest txid.
        let previous = destination.last().map(DestinationTail::from);
        let previous_max = previous.map_or(TXID(0), |tail| tail.max_txid);
        // Without a hint, or with one that this listing refuted, the check
        // after publication also reads the complete level.
        let first = destination.first().map(DestinationTail::from);
        let verify_from = previous.filter(|_| first.is_some() && first == self.destination_tail);
        let Some(next) = previous_max.0.checked_add(1) else {
            return Ok(CompactionResult {
                covered_txid: previous_max,
                output: None,
                destination_tail: previous,
                left_from_ms: None,
            });
        };
        let seek = TXID(next.max(self.base.0));
        let source_level = destination_level - 1;
        let mut available = self
            .client
            .ltx_files_bounded(source_level, seek, self.max_files)
            .await?;
        // The listing offset compares minimum txids. A direct drain can start
        // before `seek` and still contain the only copy of its uncovered tail.
        // Keep the bounded listing for ordinary rows, but search behind the
        // offset before reporting a gap or no work.
        if available.first().is_none_or(|file| file.min_txid != seek) {
            available = self.client.ltx_files(source_level, TXID(0)).await?;
        }
        available.sort_by_key(|file| (file.min_txid, std::cmp::Reverse(file.max_txid)));
        let mut source = Vec::new();
        let mut input_bytes = 0u64;
        let mut next = seek;
        for file in available {
            if file.max_txid < next {
                continue;
            }
            if file.min_txid > next {
                if source.is_empty() {
                    return Err(invalid(
                        "the compaction source does not continue the destination level",
                    ));
                }
                break;
            }
            let size = u64::try_from(file.size)
                .map_err(|_| invalid("a compaction source has a negative size"))?;
            if source.len() == self.max_files {
                break;
            }
            let total = input_bytes
                .checked_add(size)
                .ok_or_else(|| invalid("the compaction source size overflows"))?;
            if total > self.max_input_bytes {
                if source.is_empty() {
                    let output = self
                        .compact_large_source(destination_level, seek, file, verify_from)
                        .await?;
                    return Ok(CompactionResult {
                        covered_txid: output.info.max_txid,
                        destination_tail: Some(DestinationTail::from(&output.info)),
                        left_from_ms: None,
                        output: Some(output),
                    });
                }
                break;
            }
            input_bytes = total;
            let reaches_end = file.max_txid == TXID(u64::MAX);
            next = TXID(file.max_txid.0.saturating_add(1));
            source.push(file);
            if reaches_end {
                break;
            }
        }
        if source.is_empty() {
            return Ok(CompactionResult {
                covered_txid: previous_max,
                output: None,
                destination_tail: previous,
                left_from_ms: None,
            });
        }

        let mut readers = Vec::with_capacity(source.len());
        let mut local_input_files = 0usize;
        let (mut began, mut left_from_ms) = (None, None);
        for file in &source {
            if on_disk && file.size as u64 >= FROM_THE_DISK_BYTES {
                if self.max_span_ms.is_some() && !readers.is_empty() {
                    left_from_ms = Some(0);
                    break;
                }
                let (input, local) = self.source_file(file).await?;
                local_input_files += usize::from(local);
                let reader = ScratchReader::new(input)?;
                if reader.len != file.size as u64 {
                    return Err(invalid("a compaction source size changed"));
                }
                readers.push(Source::File(BufReader::new(reader)));
                if self.max_span_ms.is_some() {
                    left_from_ms = (source.len() > 1).then_some(0);
                    break;
                }
                continue;
            }
            let bytes = match self.local_source(file) {
                Some(filename) => match self.host.read_file(filename).await {
                    Ok(bytes) => {
                        local_input_files += 1;
                        bytes
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        self.client
                            .open_ltx_file(file.level, file.min_txid, file.max_txid)
                            .await?
                    }
                    Err(error) => return Err(Error::Io(error)),
                },
                None => {
                    self.client
                        .open_ltx_file(file.level, file.min_txid, file.max_txid)
                        .await?
                }
            };
            if let Some(span) = self.max_span_ms {
                let at = crate::ltx::Header::parse(&bytes)?.timestamp;
                if at.saturating_sub(*began.get_or_insert(at)) >= span {
                    left_from_ms = Some(at);
                    break;
                }
            }
            readers.push(Source::Memory(Cursor::new(bytes)));
        }
        source.truncate(readers.len());
        let input_bytes: u64 = source.iter().map(|file| file.size as u64).sum();
        let min_txid = seek;
        let max_txid = source
            .iter()
            .map(|file| file.max_txid)
            .max()
            .ok_or_else(|| invalid("the compaction source is empty"))?;
        let ranges: Vec<_> = source
            .iter()
            .map(|file| (file.min_txid, file.max_txid))
            .collect();
        let output = match on_disk && input_bytes >= LARGE_MERGE_BYTES {
            true => Some(self.scratch_file().await?),
            false => None,
        };

        // The merge is pure CPU over as much as 64 MiB and must not hold a
        // runtime worker: a restart drain runs rounds back-to-back, and on a
        // 4-vCPU node two pegged workers starved co-owned cells' durable
        // writes (2026-08-12 fleet roll).
        let (header, output) = self
            .host
            .run_blocking(move || {
                fn merge<W: Write>(
                    writer: W,
                    readers: Vec<Source>,
                    min_txid: TXID,
                    ranges: &[(TXID, TXID)],
                ) -> Result<(crate::ltx::Header, W)> {
                    let mut compactor = Compactor::new(writer, readers);
                    compactor.header_flags = HEADER_FLAG_NO_CHECKSUM;
                    compactor.compact_from(min_txid, ranges)?;
                    Ok((compactor.header(), compactor.into_writer()))
                }
                let Some(output) = output else {
                    let (header, bytes) = merge(Vec::new(), readers, min_txid, &ranges)?;
                    return Ok((header, Merged::Memory(bytes)));
                };
                let writer = BufWriter::new(UploadFile::empty(output));
                let (header, writer) = merge(writer, readers, min_txid, &ranges)?;
                let output = writer
                    .into_inner()
                    .map_err(|error| Error::Io(error.into_error()))?;
                Ok::<_, Error>((header, Merged::File(output)))
            })
            .await
            .map_err(|_| invalid("the compaction merge task panicked"))??;
        if header.min_txid != min_txid || header.max_txid != max_txid {
            return Err(invalid(
                "a compaction source key does not match its LTX header",
            ));
        }
        let info = match output {
            Merged::Memory(output) => {
                self.client
                    .write_ltx_file(destination_level, min_txid, max_txid, &output)
                    .await?
            }
            Merged::File(output) => {
                let host = self.host.clone();
                self.client
                    .write_ltx_file_from_file(destination_level, min_txid, max_txid, output, host)
                    .await?
            }
        };

        if self.verify {
            self.verified_files(destination_level, verify_from).await?;
        }
        Ok(CompactionResult {
            covered_txid: info.max_txid,
            destination_tail: Some(DestinationTail::from(&info)),
            left_from_ms,
            output: Some(CompactionOutput {
                info,
                input_files: source.len(),
                input_bytes,
                local_input_files,
            }),
        })
    }

    // A direct drain can produce one object larger than the entire input
    // budget. Deferring it forever stalls the level; buffering it defeats the
    // node's memory limit. Spool remote bytes and the output to anonymous files
    // and merge one page at a time. The codec retains only its page index.
    async fn compact_large_source(
        &self,
        destination_level: i32,
        min: TXID,
        source: FileInfo,
        verify_from: Option<DestinationTail>,
    ) -> Result<CompactionOutput> {
        let (input, local) = self.source_file(&source).await?;
        let local_input_files = usize::from(local);
        let output = self.scratch_file().await?;
        let expected = (source.min_txid, source.max_txid);
        let output = self
            .host
            .run_blocking(move || {
                let reader = ScratchReader::new(input)?;
                if reader.len != source.size as u64 {
                    return Err(invalid("a compaction source size changed"));
                }
                // Buffered adapters avoid a syscall for every codec field.
                let mut compactor = Compactor::new(
                    BufWriter::new(UploadFile::empty(output)),
                    vec![BufReader::new(reader)],
                );
                compactor.header_flags = HEADER_FLAG_NO_CHECKSUM;
                compactor.compact_from(min, &[expected])?;
                let output = compactor
                    .into_writer()
                    .into_inner()
                    .map_err(|error| Error::Io(error.into_error()))?;
                Ok::<_, Error>(output)
            })
            .await
            .map_err(|_| invalid("the compaction merge task panicked"))??;
        let info = self
            .client
            .write_ltx_file_from_file(
                destination_level,
                min,
                source.max_txid,
                output,
                self.host.clone(),
            )
            .await?;
        if self.verify {
            self.verified_files(destination_level, verify_from).await?;
        }
        Ok(CompactionOutput {
            info,
            input_files: 1,
            input_bytes: source.size as u64,
            local_input_files,
        })
    }

    /// Where this node keeps a source, if it does.
    fn local_source(&self, source: &FileInfo) -> Option<String> {
        let path = self.local_path.as_ref()?;
        Some(ltx_file_path(
            &path.to_string_lossy(),
            source.level as u32,
            source.min_txid,
            source.max_txid,
        ))
    }

    /// A source as an open file, and whether this node had it. One that only the
    /// bucket has comes into a scratch file, part by part.
    async fn source_file(&self, source: &FileInfo) -> Result<(crate::host::HostFile, bool)> {
        if let Some(path) = self.local_source(source) {
            let host = self.host.clone();
            let opened = self
                .host
                .run_blocking(move || host.open(Path::new(&path)))
                .await
                .map_err(|_| invalid("the compaction file task panicked"))?;
            match opened {
                Ok(file) => return Ok((file, true)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(Error::Io(error)),
            }
        }
        let mut scratch = self.scratch_file().await?;
        let mut offset = 0;
        while offset < source.size as u64 {
            let len = (source.size as u64 - offset).min(1 << 20);
            let bytes = self
                .client
                .read_range(source.level, source.min_txid, source.max_txid, offset, len)
                .await?;
            if bytes.len() as u64 != len {
                return Err(invalid("a compaction source range is short"));
            }
            scratch = self
                .host
                .run_blocking(move || {
                    scratch.write_all(&bytes)?;
                    Ok::<_, Error>(scratch)
                })
                .await
                .map_err(|_| invalid("the compaction file task panicked"))??;
            offset += len;
        }
        Ok((scratch, false))
    }

    async fn scratch_file(&self) -> Result<crate::host::HostFile> {
        let filesystem = self.host.filesystem();
        let directory = self.local_path.clone();
        self.host
            .run_blocking(move || filesystem.temporary_file(directory.as_deref()))
            .await
            .map_err(|_| invalid("the compaction file task panicked"))?
            .map_err(Error::Io)
    }

    /// Verifies that a destination level has neither gaps nor overlaps.
    pub async fn verify_level(&self, level: i32) -> Result<()> {
        self.verified_files(level, None).await?;
        Ok(())
    }

    /// Lists a level from `tail`, or from its start without one, and verifies
    /// the continuity of what it lists.
    async fn verified_files(
        &self,
        level: i32,
        tail: Option<DestinationTail>,
    ) -> Result<Vec<FileInfo>> {
        if let Some(tail) = tail {
            let files = self.client.ltx_files(level, tail.min_txid).await?;
            if files.first().map(DestinationTail::from) == Some(tail) {
                Self::verify_files(&files, tail.min_txid)?;
                return Ok(files);
            }
        }
        let files = self.client.ltx_files(level, TXID(0)).await?;
        Self::verify_files(&files, self.base)?;
        Ok(files)
    }

    fn verify_files(files: &[FileInfo], first: TXID) -> Result<()> {
        if files.first().is_some_and(|file| file.min_txid != first)
            || files.iter().any(|file| file.min_txid > file.max_txid)
        {
            return Err(invalid("the compaction level is not contiguous"));
        }
        for pair in files.windows(2) {
            if pair[0].max_txid.0.checked_add(1) != Some(pair[1].min_txid.0) {
                return Err(invalid("the compaction level is not contiguous"));
            }
        }
        Ok(())
    }
}

fn invalid(message: &'static str) -> Error {
    Error::Other(message.into())
}

/// Whether a scratch file cannot be had here, as opposed to an error of the store or
/// of a source: those would only fail once more.
fn no_room(error: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        error.kind(),
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded | ErrorKind::Unsupported
    )
}

/// A source of this size is read from its file during the merge. Smaller ones are
/// many, and each open file costs a descriptor: at most 256 fit in the budget.
const FROM_THE_DISK_BYTES: u64 = 256 * 1024;

/// The merge of so many source bytes goes to a scratch file and from there to the
/// bucket. The sources and the merge of one round were up to 128 MiB in memory, and
/// two rounds run at once.
const LARGE_MERGE_BYTES: u64 = 4 << 20;

enum Source {
    Memory(Cursor<Vec<u8>>),
    File(BufReader<ScratchReader>),
}

impl Read for Source {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Memory(source) => source.read(bytes),
            Self::File(source) => source.read(bytes),
        }
    }
}

enum Merged {
    Memory(Vec<u8>),
    File(UploadFile),
}

pub(crate) struct ScratchReader {
    file: crate::host::HostFile,
    offset: u64,
    len: u64,
}

impl ScratchReader {
    pub(crate) fn new(mut file: crate::host::HostFile) -> std::io::Result<Self> {
        let len = file.file_len()?;
        Ok(Self {
            file,
            offset: 0,
            len,
        })
    }
}

impl Read for ScratchReader {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let len = (self.len - self.offset).min(bytes.len() as u64) as usize;
        if len == 0 {
            return Ok(0);
        }
        bytes[..len].copy_from_slice(&self.file.read_exact_at(self.offset, len)?);
        self.offset += len as u64;
        Ok(len)
    }
}
