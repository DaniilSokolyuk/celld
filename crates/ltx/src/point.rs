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
use crate::paged::RangeReader;
use crate::{LtxHost, TXID};
use futures_util::{stream, StreamExt, TryStreamExt};
use std::io::{BufReader, BufWriter, Read, Write};
use std::sync::{Arc, Mutex};

/// One read from the store, and how many are under way together.
const CHUNK: u64 = 4 << 20;
const READS: usize = 8;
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
    let first = plan.first().ok_or(Error::TxNotAvailable)?;
    if first.min_txid != TXID(1) || plan.iter().any(|file| file.max_txid > max) {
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
            let len = (size - offset).min(CHUNK);
            chunks.push((file, offset, len));
            offset += len;
        }
    }

    let mut spool = scratch(host).await?;
    let mut reads = stream::iter(chunks)
        .map(|(file, offset, len)| async move {
            let bytes = client
                .read_range(file.level, file.min_txid, file.max_txid, offset, len)
                .await?;
            if bytes.len() as u64 != len {
                return Err(Error::LTXCorrupted);
            }
            Ok(bytes)
        })
        .buffered(READS);
    while let Some(bytes) = reads.try_next().await? {
        spool = on_host(host, move || {
            spool.write_all(&bytes)?;
            Ok(spool)
        })
        .await?;
    }

    let output = scratch(host).await?;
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
        merge.compact_as(max, timestamp)?;
        let output = merge
            .into_writer()
            .into_inner()
            .map_err(|error| Error::Io(error.into_error()))?;
        Ok(output.0)
    })
    .await
}

/// All inputs of [`join`] together have about this much in memory.
const JOIN_BUFFERS: usize = 8 << 20;

/// Merges `files`, which follow each other, into `output`: one file of their
/// transactions up to the last one. `source` is the epoch that they continue, 0 if they
/// begin with a snapshot. The file says so in its header, as the marker of an epoch does.
///
/// Every input is read in order, straight from its object. This blocks its thread.
pub fn join(
    reader: &dyn RangeReader,
    files: &[FileInfo],
    timestamp: i64,
    source: u64,
    output: HostFile,
) -> Result<HostFile> {
    let last = files.last().ok_or(Error::TxNotAvailable)?.max_txid;
    let buffer = (JOIN_BUFFERS / files.len()).clamp(32 << 10, 1 << 20);
    let mut inputs = Vec::with_capacity(files.len());
    for info in files {
        let end = u64::try_from(info.size).map_err(|_| Error::LTXCorrupted)?;
        let object = Object {
            reader,
            info,
            offset: 0,
            end,
        };
        inputs.push(BufReader::with_capacity(buffer, object));
    }
    let mut merge = Compactor::new(BufWriter::with_capacity(256 << 10, Sink(output)), inputs);
    merge.header_flags = HEADER_FLAG_NO_CHECKSUM;
    merge.source = source;
    merge.compact_as(last, timestamp)?;
    let output = merge
        .into_writer()
        .into_inner()
        .map_err(|error| Error::Io(error.into_error()))?;
    Ok(output.0)
}

/// One object of the store, read in order.
struct Object<'a> {
    reader: &'a dyn RangeReader,
    info: &'a FileInfo,
    offset: u64,
    end: u64,
}

impl Read for Object<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let len = (self.end - self.offset).min(bytes.len() as u64);
        if len == 0 {
            return Ok(0);
        }
        let read = self.reader.read_range(self.info, self.offset, len);
        let read = read.map_err(|error| std::io::Error::other(error.to_string()))?;
        if read.len() as u64 != len {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        bytes[..read.len()].copy_from_slice(&read);
        self.offset += len;
        Ok(read.len())
    }
}

async fn scratch(host: &LtxHost) -> Result<HostFile> {
    let filesystem = host.filesystem();
    on_host(host, move || Ok(filesystem.temporary_file(None)?)).await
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
