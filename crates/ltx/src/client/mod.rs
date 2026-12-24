//! client — the `ReplicaClient` trait.
//!
//! Ported from litestream@v0.5.11 `replica_client.go`. The trait is the storage
//! abstraction that every backend implements.
//!
//! # I/O
//! Go's `ReplicaClient` uses `io.Reader`/`io.ReadCloser`. We take/return owned
//! byte buffers (`&[u8]` / `Vec<u8>`) for ordinary replication. Oversized
//! compaction uses ranged reads and uploads a scratch file in bounded chunks.

use crate::compaction_level::SNAPSHOT_LEVEL;
use crate::error::Result;
use crate::ltx::FileInfo;
use crate::TXID;
use async_trait::async_trait;
use futures_util::stream;
use futures_util::StreamExt;
use futures_util::TryStreamExt;

pub mod bundle;
pub mod epochs;
pub mod file;
pub mod object_store;

/// The LTX files of one epoch, by level.
pub type Levels = Vec<Vec<FileInfo>>;

/// Listings of one epoch in flight, for a client that lists each level.
const LIST_CONCURRENCY: usize = 4;

/// One bounded read from a file that goes up, dispatched through its host. Each read
/// looks at the length first, so what an upload has read is the whole of the file.
///
/// An error of the file is an [`Error::Ltx`](crate::Error::Ltx) with the name of the
/// object, and none of the store is: only this one tells about the disk of the node.
pub(crate) async fn read_upload_chunk(
    (level, min_txid, max_txid): (i32, TXID, TXID),
    mut upload: crate::UploadFile,
    host: &crate::LtxHost,
    offset: u64,
    limit: usize,
) -> Result<(crate::UploadFile, Vec<u8>)> {
    host.run_blocking(move || -> std::io::Result<_> {
        let (length, found) = (upload.length, upload.file.file_len()?);
        if found != length {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("the file has {found} bytes, and {length} were written"),
            ));
        }
        let len = length.saturating_sub(offset).min(limit as u64) as usize;
        let bytes = upload.file.read_exact_at(offset, len)?;
        Ok((upload, bytes))
    })
    .await
    .map_err(|error| crate::error::Error::Other(error.to_string().into()))?
    .map_err(|error| {
        let (min, max) = (min_txid.0, max_txid.0);
        let error = crate::new_ltx_error("read", "", level, min, max, error.into());
        crate::Error::Ltx(Box::new(error))
    })
}

/// Client for reading and writing LTX files on a replica backend.
///
/// Ported from the `ReplicaClient` interface (replica_client.go:19-51). Methods
/// take a compaction `level` (0 = L0, the only level in the one-shot scope).
#[async_trait]
pub trait ReplicaClient: Send + Sync {
    /// Returns all LTX files for `level`, sorted ascending by `min_txid`, that
    /// start at or after `seek`.
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>>;

    /// Returns at most `limit` LTX files at or after `seek`.
    ///
    /// Remote clients can stop their object listing after they collect the
    /// requested prefix. The default keeps compatibility with local and custom
    /// clients.
    async fn ltx_files_bounded(
        &self,
        level: i32,
        seek: TXID,
        limit: usize,
    ) -> Result<Vec<FileInfo>> {
        let mut files = self.ltx_files(level, seek).await?;
        files.truncate(limit);
        Ok(files)
    }

    /// Returns the LTX files of every level, from 0 to the snapshots, each level
    /// sorted as [`Self::ltx_files`] sorts it. A remote client can answer with one
    /// listing.
    async fn ltx_files_by_level(&self) -> Result<Levels> {
        stream::iter(0..=SNAPSHOT_LEVEL)
            .map(|level| self.ltx_files(level, TXID(0)))
            .buffered(LIST_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Reads an LTX file. Returns an `io::ErrorKind::NotFound` error (wrapped)
    /// if the file does not exist.
    async fn open_ltx_file(&self, level: i32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>>;

    /// Reads bytes `[offset, offset+len)` of an LTX file. Paged restore fetches
    /// an object's trailing page index and then single page frames this way,
    /// without downloading the whole object. `offset` and `len` must lie within
    /// the object (the caller knows its size from the [`FileInfo`] listing); a
    /// short object yields the available bytes.
    ///
    /// The default reads the whole object and slices it, so a backend without a
    /// native ranged read still works; a remote backend overrides this with a
    /// ranged GET so the read cost is proportional to the range, not the object.
    async fn read_range(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        let bytes = self.open_ltx_file(level, min_txid, max_txid).await?;
        let start = (offset as usize).min(bytes.len());
        let end = start.saturating_add(len as usize).min(bytes.len());
        Ok(bytes[start..end].to_vec())
    }

    /// Writes an LTX file to the replica and returns its metadata.
    async fn write_ltx_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo>;

    /// Uploads a validated scratch file without buffering its complete body.
    /// Backends that support oversized compaction must implement this method.
    async fn write_ltx_file_from_file(
        &self,
        _level: i32,
        _min_txid: TXID,
        _max_txid: TXID,
        _file: crate::UploadFile,
        _host: crate::LtxHost,
    ) -> Result<FileInfo> {
        Err(crate::error::Error::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "the replica does not support file uploads",
        )))
    }

    /// Deletes the given LTX files.
    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()>;

    /// Deletes all files on the replica.
    async fn delete_all(&self) -> Result<()>;
}
