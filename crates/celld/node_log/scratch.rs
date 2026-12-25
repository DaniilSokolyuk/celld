// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Scratch files of the recoveries. The disk is the one of the live cells and of
//! the logs that this node follows, so a recovery takes only what is to spare,
//! and does its reads and writes away from the threads that serve requests.

use super::*;
use std::hash::Hasher as _;

/// Free space that no recovery touches. The databases of the live cells and the
/// appends of the followed logs need it meanwhile.
pub(crate) const FREE_BYTES: u64 = 512 << 20;

/// What all recoveries of this node, and the folds of its chains, may have on its disk
/// together.
pub(crate) struct Budget {
    used: std::sync::atomic::AtomicU64,
    pub(crate) limit: u64,
    pub(crate) free: u64,
    /// The databases of evicted cells, which make room for a recovery.
    pub(crate) cache: Option<Arc<Mutex<crate::replication::PreservedCache>>>,
}

impl Budget {
    pub(crate) fn from_env() -> Self {
        // Startup reports a value that is not a number.
        let megabytes = crate::env_vars::with_default("CELLD_RECOVERY_SCRATCH_MB", 2048_usize);
        Self {
            used: Default::default(),
            limit: (megabytes.unwrap_or(2048) as u64).saturating_mul(1 << 20),
            free: FREE_BYTES,
            cache: None,
        }
    }

    /// Rows that only a dead log has are worth more than copies of databases that the
    /// bucket has too. A fold only saves requests, so it does not ask for this.
    pub(crate) async fn ask_the_cache(&self, bytes: u64) {
        let used = self.used.load(Ordering::SeqCst).saturating_add(bytes);
        let Some(cache) = self.cache.clone().filter(|_| used <= self.limit) else {
            return;
        };
        let bytes = self.free.saturating_add(bytes);
        let room = move || cache.lock().unwrap().make_room(bytes);
        if let Ok(Err(error)) = crate::asyncrt::blocking(room).await {
            tracing::warn!(%error, "the local cache could not make room for a recovery");
        }
    }

    #[cfg(test)]
    pub(super) fn used(&self) -> u64 {
        self.used.load(Ordering::SeqCst)
    }

    /// Room for `bytes` of a fold of a chain, until the answer is dropped. A dead log
    /// is more urgent, so a quarter of the limit stays free for the recoveries.
    pub(crate) fn reserve(
        self: &Arc<Self>,
        bytes: u64,
        directory: &Path,
    ) -> std::io::Result<Reserved> {
        self.take(bytes, self.limit / 4, directory)?;
        Ok(Reserved {
            budget: self.clone(),
            bytes,
        })
    }

    pub(super) fn take(&self, bytes: u64, spare: u64, directory: &Path) -> std::io::Result<()> {
        let full = |why| Err(std::io::Error::new(std::io::ErrorKind::StorageFull, why));
        let limit = self.limit.saturating_sub(spare);
        let taken = self
            .used
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                Some(used + bytes).filter(|used| *used <= limit)
            });
        if taken.is_err() {
            return full("the recoveries of this node use their share of the disk");
        }
        let result = match space(directory).map(|disk| disk.free) {
            Ok(free) if free >= self.free.saturating_add(bytes) => return Ok(()),
            Ok(_) => full("the disk has no room to spare for a recovery"),
            Err(error) => Err(error),
        };
        self.used.fetch_sub(bytes, Ordering::SeqCst);
        result
    }
}

pub(crate) struct Reserved {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// A file system, as an unprivileged process can use it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Space {
    pub(crate) free: u64,
    pub(crate) total: u64,
}

pub(crate) fn space(path: &Path) -> std::io::Result<Space> {
    use std::os::unix::ffi::OsStrExt as _;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is a C string, and the call fills the whole structure when
    // it returns zero.
    let stat = unsafe {
        if libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        stat.assume_init()
    };
    #[allow(clippy::unnecessary_cast)] // The width differs by platform.
    let bytes = |blocks| (blocks as u64).saturating_mul(stat.f_frsize as u64);
    Ok(Space {
        free: bytes(stat.f_bavail),
        total: bytes(stat.f_blocks),
    })
}

/// Bytes of a scratch file, with their hash. A disk can return zeros for a block
/// that it lost, and as rows they would look like nothing to do.
#[derive(Clone, Copy, Debug)]
pub(super) struct Segment {
    offset: u64,
    pub(super) length: usize,
    check: u64,
}

const WRITE_BYTES: usize = 1 << 20;

/// Writes one segment after the other.
pub(super) struct Writer {
    file: celld_ltx::HostFile,
    buffer: Vec<u8>,
    start: u64,
    at: u64,
    hasher: std::collections::hash_map::DefaultHasher,
    segments: Vec<Segment>,
}

impl Writer {
    pub(super) fn put(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.hasher.write(bytes);
        self.at += bytes.len() as u64;
        self.buffer.extend_from_slice(bytes);
        if self.buffer.len() >= WRITE_BYTES {
            self.file.write_all(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }

    /// End the segment.
    pub(super) fn end(&mut self) {
        self.segments.push(Segment {
            offset: self.start,
            length: (self.at - self.start) as usize,
            check: std::mem::take(&mut self.hasher).finish(),
        });
        self.start = self.at;
    }
}

/// A scratch file without a name, so a process that ends leaves nothing. All
/// writes come before the first read.
pub(super) struct Scratch {
    /// Gone while a thread works with it, and for good when that failed.
    file: Option<celld_ltx::HostFile>,
    pub(super) length: u64,
    taken: u64,
    budget: Arc<Budget>,
    directory: PathBuf,
}

impl Scratch {
    pub(super) fn open(manager: &NodeLogManager) -> std::io::Result<Self> {
        let (file, directory) = manager.ltx.scratch_file()?;
        Ok(Self {
            file: Some(file),
            length: 0,
            taken: 0,
            budget: manager.scratch.clone(),
            directory,
        })
    }

    /// Append what `write` puts, at most `bytes`, and leave `spare` of the budget
    /// to others. After an error the file holds what it held before.
    pub(super) async fn append(
        &mut self,
        bytes: u64,
        spare: u64,
        write: impl FnOnce(&mut Writer) -> std::io::Result<()> + Send + 'static,
    ) -> std::io::Result<Vec<Segment>> {
        self.budget.ask_the_cache(bytes).await;
        let file = self.file.take().ok_or_else(lost)?;
        if let Err(error) = self.budget.take(bytes, spare, &self.directory) {
            self.file = Some(file);
            return Err(error);
        }
        self.taken += bytes;
        let start = self.length;
        let written = crate::asyncrt::blocking(move || {
            let mut writer = Writer {
                file,
                buffer: Vec::with_capacity(WRITE_BYTES.min(bytes as usize + 1)),
                start,
                at: start,
                hasher: Default::default(),
                segments: Vec::new(),
            };
            let result = write(&mut writer).and_then(|()| {
                writer.file.write_all(&writer.buffer)?;
                writer.file.leave_cache()
            });
            if result.is_err() {
                // Give the space back now: others need it.
                let _ = writer.file.truncate(start);
            }
            (writer.file, result.map(|()| (writer.at, writer.segments)))
        });
        let (file, result) = written.await.map_err(std::io::Error::other)?;
        self.file = Some(file);
        match result {
            Ok((length, segments)) => {
                self.length = length;
                Ok(segments)
            }
            Err(error) => {
                self.give_back(bytes);
                Err(error)
            }
        }
    }

    pub(super) async fn read(&mut self, segment: Segment) -> std::io::Result<Vec<u8>> {
        let mut file = self.file.take().ok_or_else(lost)?;
        let read = crate::asyncrt::blocking(move || {
            let read = file.read_exact_at(segment.offset, segment.length);
            let read = read.and_then(|bytes| {
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                hasher.write(&bytes);
                if hasher.finish() != segment.check {
                    let why = "a scratch file does not hold what was written to it";
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, why));
                }
                Ok(bytes)
            });
            (file, read)
        });
        let (file, read) = read.await.map_err(std::io::Error::other)?;
        self.file = Some(file);
        read
    }

    #[cfg(test)]
    pub(super) fn map_file_for_test(
        &mut self,
        map: impl FnOnce(celld_ltx::HostFile) -> celld_ltx::HostFile,
    ) {
        self.file = self.file.take().map(map);
    }

    fn give_back(&mut self, bytes: u64) {
        self.taken -= bytes;
        self.budget.used.fetch_sub(bytes, Ordering::SeqCst);
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        self.give_back(self.taken);
    }
}

fn lost() -> std::io::Error {
    std::io::Error::other("a scratch file was lost")
}
