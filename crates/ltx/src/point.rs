//! A snapshot of a replica at one of its transactions.
//!
//! A restore builds the database image in memory. This module merges the same
//! plan page by page from a scratch file into another one, so its memory does
//! not depend on the size of the database. The output is a snapshot that says
//! which transactions it stands for: it can open a chain of its own.

use crate::client::ReplicaClient;
use crate::compactor::Compactor;
use crate::error::{Error, Result};
use crate::host::HostFile;
use crate::ltx::{FileInfo, HEADER_FLAG_NO_CHECKSUM};
use crate::{LtxHost, TXID};
use futures_util::{stream, StreamExt, TryStreamExt};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// Where a merge keeps its two scratch files, and how it reads the store.
pub struct Scratch {
    /// `None` is the directory of the system.
    pub directory: Option<PathBuf>,
    /// Reads under way together, and the size of each. They are in memory.
    pub reads: usize,
    pub read_bytes: u64,
}

impl Default for Scratch {
    fn default() -> Self {
        Self {
            directory: None,
            reads: 8,
            read_bytes: 4 << 20,
        }
    }
}

/// The buffer of each input of the merge. A plan can have thousands of them.
const INPUT_BUFFER: usize = 8 << 10;

/// Merges `plan`, which starts with a snapshot, into one snapshot of the
/// transactions `1..=max`. `max` can be after the plan's last transaction: the
/// database is the plan's, and the chain it opens goes on after `max`.
pub async fn snapshot_at<C: ReplicaClient>(
    client: &C,
    plan: &[FileInfo],
    max: TXID,
    timestamp: i64,
    host: &LtxHost,
) -> Result<HostFile> {
    snapshot_with(client, plan, max, timestamp, host, &Scratch::default()).await
}

/// [`snapshot_at`] with its own scratch files and reads.
pub async fn snapshot_with<C: ReplicaClient>(
    client: &C,
    plan: &[FileInfo],
    max: TXID,
    timestamp: i64,
    host: &LtxHost,
    scratch_in: &Scratch,
) -> Result<HostFile> {
    let first = plan.first().ok_or(Error::TxNotAvailable)?;
    if first.min_txid != TXID(1) {
        return Err(Error::TxNotAvailable);
    }
    merge(client, plan, max, timestamp, 0, host, scratch_in).await
}

/// Merges `files`, which follow each other, into one file of their transactions up to
/// `max`. `source` is the epoch that they continue, 0 if they begin with a snapshot. The
/// file says so in its header, as the marker of an epoch does.
pub async fn merge<C: ReplicaClient>(
    client: &C,
    files: &[FileInfo],
    max: TXID,
    timestamp: i64,
    source: u64,
    host: &LtxHost,
    scratch_in: &Scratch,
) -> Result<HostFile> {
    let plan = files;
    if plan.is_empty() || plan.iter().any(|file| file.max_txid > max) {
        return Err(Error::TxNotAvailable);
    }
    let mut chunks = Vec::new();
    let mut inputs = Vec::with_capacity(plan.len());
    let mut end = 0_u64;
    for file in plan {
        let size = u64::try_from(file.size).map_err(|_| Error::LTXCorrupted)?;
        inputs.push((end, end + size));
        end += size;
        let mut offset = 0;
        while offset < size {
            let len = (size - offset).min(scratch_in.read_bytes.max(1));
            chunks.push((file, offset, len));
            offset += len;
        }
    }

    let mut spool = scratch(host, scratch_in).await?;
    // A Vec first: a closure in the state of this future would make it higher-ranked
    // over the borrow of the plan, and then no task can own it.
    let reads: Vec<_> = chunks
        .into_iter()
        .map(|(file, offset, len)| async move {
            let bytes = client
                .read_range(file.level, file.min_txid, file.max_txid, offset, len)
                .await?;
            if bytes.len() as u64 != len {
                return Err(Error::LTXCorrupted);
            }
            Ok(bytes)
        })
        .collect();
    let mut reads = stream::iter(reads).buffered(scratch_in.reads.max(1));
    while let Some(bytes) = reads.try_next().await? {
        spool = on_host(host, move || {
            spool.write_all(&bytes)?;
            Ok(spool)
        })
        .await?;
    }

    let output = scratch(host, scratch_in).await?;
    on_host(host, move || {
        let spool = Arc::new(Mutex::new(spool));
        let readers = inputs
            .into_iter()
            .map(|(offset, end)| {
                let file = spool.clone();
                BufReader::with_capacity(INPUT_BUFFER, Slice { file, offset, end })
            })
            .collect();
        let mut merge = Compactor::new(BufWriter::with_capacity(1 << 20, Sink(output)), readers);
        merge.header_flags = HEADER_FLAG_NO_CHECKSUM;
        merge.source = source;
        merge.compact_as(max, timestamp)?;
        let output = merge
            .into_writer()
            .into_inner()
            .map_err(|error| Error::Io(error.into_error()))?;
        Ok(output.0)
    })
    .await
}

async fn scratch(host: &LtxHost, scratch: &Scratch) -> Result<HostFile> {
    let (filesystem, directory) = (host.filesystem(), scratch.directory.clone());
    on_host(host, move || {
        Ok(filesystem.temporary_file(directory.as_deref())?)
    })
    .await
}

async fn on_host<T: Send + 'static>(
    host: &LtxHost,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    host.run_blocking(work)
        .await
        .map_err(|error| Error::Other(error.to_string().into()))?
}

/// One input in the scratch file that holds them all.
struct Slice {
    file: Arc<Mutex<HostFile>>,
    offset: u64,
    end: u64,
}

impl Read for Slice {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let len = (self.end - self.offset).min(bytes.len() as u64) as usize;
        if len == 0 {
            return Ok(0);
        }
        let mut file = self.file.lock().expect("one thread reads the inputs");
        bytes[..len].copy_from_slice(&file.read_exact_at(self.offset, len)?);
        self.offset += len as u64;
        Ok(len)
    }
}

struct Sink(HostFile);

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
