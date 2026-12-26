// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Shared replication primitives for the in-process LTX backend
//! ([`crate::ltx_repl::LtxRepl`]). Each cell db lives at
//! `<watch>/<cell>/ltx/e<epoch>/db.sqlite` and replicates to
//! `cells/<cell>/ltx/e<epoch>/` in the bucket — epoch-in-prefix is the
//! data-path fence: a stale owner writes a dead prefix.
use crate::node_log::scratch::Space;
use celld_ltx::paged_vfs::Cut;
use rusqlite::Connection;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

/// The first retry delay for a cell-release operation.
///
/// The actor doubles this delay up to [`CELL_RELEASE_RETRY_MAX_MS`] while a
/// host keeps a cell. The snapshot publisher uses it as the first step of a
/// linear backoff after the L0 proof passes.
pub(crate) const CELL_RELEASE_RETRY_BASE_MS: u64 = 50;

/// The longest delay between two attempts to make a host release a cell.
pub(crate) const CELL_RELEASE_RETRY_MAX_MS: u64 = 5_000;

/// The remote artifact that a successor can use after an eviction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionRestoreArtifact {
    /// A full L9 snapshot covers the closed database.
    Snapshot,
    /// The proven additive L0 chain remains the restore path.
    L0Chain,
    /// Nobody wrote in this epoch, so the chain of the epochs before it is the database.
    Unwritten,
}

/// The one bit that lets a revocable eviction give the cell back.
///
/// The core sets it when a request arrives for a cell in `Phase::Cleaning`,
/// after the runtime is gone and before the eviction has taken the database.
/// `LtxRepl::evict` reads it at the points where it can still stop, which are
/// the points before the handoff snapshot becomes visible. The request also
/// wakes the actor's release loop from its backoff, so that `evict` reads the
/// bit at once.
#[derive(Default)]
pub struct EvictionAbandon {
    requested: std::sync::atomic::AtomicBool,
    wake: tokio::sync::Notify,
}

impl EvictionAbandon {
    /// Ask the eviction to stop. Repeating the request changes nothing, so a
    /// second waiting request costs no more than the first.
    pub fn request(&self) {
        if !self
            .requested
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            // One stored permit: a request that lands before the wait starts
            // is not lost, and only one wait ends early for it.
            self.wake.notify_one();
        }
    }

    pub fn requested(&self) -> bool {
        self.requested.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Wait for the request. This completes once for each signal: a release
    /// that still fails after the request must back off again, not spin. Only
    /// one task may wait.
    pub(crate) async fn woken(&self) {
        self.wake.notified().await;
    }
}

/// The eviction stopped and left the cell resident at its own epoch.
///
/// This is an error so that it travels the path a failed release already
/// takes, and it is a distinct type so that the shell tells it apart from a
/// release that should be retried. Retrying an abandoned eviction would evict
/// the cell the abandonment just saved.
#[derive(Debug)]
pub struct EvictionAbandoned {
    pub cell: String,
    pub epoch: u64,
}

impl std::fmt::Display for EvictionAbandoned {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "abandoned the eviction of {} epoch {}; a request arrived before \
             the handoff snapshot became visible",
            self.cell, self.epoch
        )
    }
}

impl std::error::Error for EvictionAbandoned {}

/// The eviction has not begun: the isolate of the cell runs a long turn, and the cell is as
/// it was. An error for the same reason as [`EvictionAbandoned`].
#[derive(Debug)]
pub struct IsolateBusy;

impl std::fmt::Display for IsolateBusy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("another object runs a long turn in the isolate")
    }
}

impl std::error::Error for IsolateBusy {}

/// The device failed the final capture of a cleanup on the cell's own files.
/// Every attempt fails the same way, so the shell reports the stop as failed
/// instead of retrying it, and the core discards the database.
#[derive(Debug)]
pub struct DatabaseUnreadable {
    pub cell: String,
    pub epoch: u64,
}

impl std::fmt::Display for DatabaseUnreadable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "the final capture of {} epoch {} cannot read its database",
            self.cell, self.epoch
        )
    }
}

impl std::error::Error for DatabaseUnreadable {}

/// Outcome of a blocking replication wait on one cell db.
pub enum SyncWait {
    /// The latest local commit is in the bucket.
    Durable,
    /// The replicator does not track this cell; the caller decides its
    /// fallback.
    Unsupported,
    /// The wait failed, with why, or timed out.
    Failed(anyhow::Error),
}

pub struct RestoredSnapshot {
    pub epoch: u64,
    path: PathBuf,
    directory: PathBuf,
    filesystem: Arc<dyn celld_ltx::FileSystem>,
}

impl RestoredSnapshot {
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Construct a snapshot whose `directory` is removed on drop, handing the
    /// caller an inspection copy with RAII cleanup.
    pub(crate) fn new(
        epoch: u64,
        path: PathBuf,
        directory: PathBuf,
        filesystem: Arc<dyn celld_ltx::FileSystem>,
    ) -> Self {
        Self {
            epoch,
            path,
            directory,
            filesystem,
        }
    }
}

impl Drop for RestoredSnapshot {
    fn drop(&mut self) {
        let _ = self.filesystem.remove_dir_all(&self.directory);
    }
}

#[derive(Clone)]
pub struct StorageCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

pub struct ActivationOptions<'a> {
    pub cell: &'a str,
    pub epoch: u64,
    /// The epoch-one ownership record was created conditionally by this
    /// activation. No earlier replica can exist for this cell.
    pub fresh: bool,
    /// This activation seized the cell from a DIFFERENT node. When false the
    /// ownership record still named us at `epoch - 1`, so no other process
    /// has written the cell since we evicted it and our preserved local
    /// state is authoritative.
    pub took_over: bool,
    /// Open the exact existing local epoch after a certified node-level
    /// handoff. This path performs no remote discovery or restore.
    pub resume_local: bool,
    /// The owner a takeover displaced, from the record version the acquire
    /// consumed. The node-log takeover interlock recovers that node's log
    /// before the restore reads or seals anything; `None` means the record
    /// was released or absent, which the release path already proved
    /// durable.
    pub prior: Option<String>,
}

pub struct ActivationResult {
    pub path: PathBuf,
    pub restored: bool,
    /// The paged VFS registered for this activation, when the restore paged
    /// instead of downloading. The local main-db file is then sparse, so every
    /// connection to `path` — the actor's included — must open through this
    /// VFS; a plain open reads holes as zeros and SQLite reports a malformed
    /// database (the 2026-09-01 cold-whale fleet failure).
    pub vfs: Option<String>,
}

/// Is this a preserved eviction snapshot? `.hibernated` is the pre-2026-08-05
/// name and is still recognised, or a node upgrading would keep those files
/// forever without counting them.
fn is_snapshot(path: &std::path::Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext == "evicted" || ext == "hibernated" || ext == PART)
}

/// The extension of a paged database that is not whole. Its holes read as zeros, so only
/// the process that knows them can use it. What an earlier process left is garbage, which
/// the next wake of the cell or the limit of the cache removes.
pub(crate) const PART: &str = "part";

/// The preserved-snapshot cache, held in memory so the prune does not have to
/// walk the data directory to discover it has nothing to do.
///
/// `celld_logic::cache::plan_eviction` states the contract this exists to
/// honour: "An empty result means the cache already fits — the common case,
/// and it must never do I/O-worthy work then." The walk that used to feed it
/// broke that promise, because finding out the cache already fits meant
/// reading every directory under the watch root and stat-ing every entry in
/// them, once a minute, forever.
///
/// Keyed by path rather than by cell and epoch: a reactivation may consume the
/// *previous* epoch's snapshot, and either the current or the legacy name, so
/// the path is the only key that covers every case uniformly.
pub(crate) struct PreservedCache {
    filesystem: Arc<dyn celld_ltx::FileSystem>,
    entries: std::collections::BTreeMap<PathBuf, celld_logic::cache::CacheEntry>,
    /// What each close of this process left, and where the chain of the snapshot ends
    /// if the close proved it: see [`crate::chain_end`]. A rebuild of the index takes
    /// what is on the disk by then, so it does not change this.
    left: std::collections::BTreeMap<PathBuf, Left>,
    bytes: u64,
    /// The memory that the cuts of the parts may take together.
    pub(crate) parts_memory: u64,
    /// Prunes served since the index was last rebuilt from the filesystem.
    /// `None` until the first adoption or while a failed mutation requires a
    /// rescan.
    since_resync: Option<u32>,
    pub(crate) disk: Arc<Disk>,
}

/// The disk of the cells, for those who ask without the lock of the cache.
pub(crate) struct Disk {
    /// The directory of the snapshots.
    watch: PathBuf,
    /// What the clones and the step of a fill that run now still may write.
    claimed: AtomicU64,
    /// How full it is. A test has a disk of its own.
    space: RwLock<SpaceOf>,
}

impl Disk {
    /// The bytes that are free beside what is claimed. Without an answer of the disk the
    /// write finds out itself.
    pub(crate) fn free(&self) -> u64 {
        let free = self.space().map_or(u64::MAX, |space| space.free);
        free.saturating_sub(self.claimed.load(Ordering::SeqCst))
    }

    fn space(&self) -> std::io::Result<Space> {
        (self.space.read().unwrap())(&self.watch)
    }

    #[cfg(test)]
    pub(crate) fn set_space(
        &self,
        space: impl Fn(&std::path::Path) -> std::io::Result<Space> + Send + Sync + 'static,
    ) {
        *self.space.write().unwrap() = Box::new(space);
    }
}

/// The cache leaves an eighth of the disk free. By default a kubelet deletes images from
/// 85 % on and evicts pods from 90 % on, so it gives way between the two.
fn reserve(total: u64) -> u64 {
    (total / 8).max(64 << 20)
}

/// Room on the disk that a clone or a step of a fill has until this is dropped.
pub(crate) struct Room {
    disk: Arc<Disk>,
    bytes: u64,
}

impl Drop for Room {
    fn drop(&mut self) {
        self.disk.claimed.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Rebuild after this many prunes. The index is maintained at every point that
/// creates or consumes a snapshot, but a failed rename or a file removed from
/// outside would drift it. Over-counting is harmless -- the node evicts a
/// little early -- while under-counting would let the cache grow past its
/// ceiling unnoticed, which is the whole thing this bounds, so the truth is
/// re-read periodically. At the 60 s prune period this is hourly.
const RESYNC_EVERY: u32 = 60;

type SpaceOf = Box<dyn Fn(&std::path::Path) -> std::io::Result<Space> + Send + Sync>;

struct Left {
    /// The time and the length of the file.
    file: (i64, u64),
    end: Option<crate::chain_end::ChainEnd>,
    /// Which pages the file has, and where the others are, if it is a part.
    cut: Option<Cut>,
}

fn cache_entry(meta: &celld_ltx::HostMetadata) -> celld_logic::cache::CacheEntry {
    celld_logic::cache::CacheEntry {
        last_used_ms: meta.modified_unix_millis,
        // The holes of a part take no room, and its removal gives none for them.
        bytes: meta.allocated,
    }
}

impl PreservedCache {
    pub(crate) fn new(
        filesystem: Arc<dyn celld_ltx::FileSystem>,
        watch: PathBuf,
        parts_memory: u64,
    ) -> Self {
        Self {
            filesystem,
            entries: std::collections::BTreeMap::new(),
            left: std::collections::BTreeMap::new(),
            bytes: 0,
            parts_memory,
            since_resync: None,
            disk: Arc::new(Disk {
                watch,
                claimed: AtomicU64::new(0),
                space: RwLock::new(Box::new(crate::node_log::scratch::space)),
            }),
        }
    }

    fn claim_room(&mut self, bytes: u64) -> Room {
        self.disk.claimed.fetch_add(bytes, Ordering::SeqCst);
        Room {
            disk: self.disk.clone(),
            bytes,
        }
    }

    #[cfg(test)]
    pub(crate) fn claimed(&self) -> u64 {
        self.disk.claimed.load(Ordering::SeqCst)
    }

    /// Whether the disk has `bytes` free beside what is claimed, or how many it lacks.
    fn has_room(&self, bytes: u64) -> Result<(), u64> {
        match bytes.saturating_sub(self.disk.free()) {
            0 => Ok(()),
            short => Err(short),
        }
    }

    /// Delete what was used longest ago until the disk has `bytes` free. When the whole
    /// cache is not enough for that, it stays.
    pub(crate) fn make_room(&mut self, bytes: u64) -> std::io::Result<bool> {
        let Err(short) = self.has_room(bytes) else {
            return Ok(true);
        };
        self.know_the_files()?;
        if self.bytes < short {
            return Ok(false);
        }
        let (evicted, error) = self.shrink(self.bytes - short);
        tracing::info!(
            event = "local_cache_gave_way",
            evicted,
            bytes = self.bytes,
            "deleted eviction snapshots for a file that needs their room"
        );
        error.map_or(Ok(self.has_room(bytes).is_ok()), Err)
    }

    /// Delete what was used longest ago when the disk is nearly full, whoever fills it.
    /// Returns how many files went.
    pub(crate) fn keep_disk_free(&mut self) -> std::io::Result<usize> {
        let Ok(disk) = self.disk.space() else {
            return Ok(0);
        };
        let short = reserve(disk.total).saturating_sub(disk.free);
        if short == 0 {
            return Ok(0);
        }
        self.know_the_files()?;
        let (evicted, error) = self.shrink(self.bytes.saturating_sub(short));
        error.map_or(Ok(evicted), Err)
    }

    /// An earlier process can have left files that no prune has seen yet.
    fn know_the_files(&mut self) -> std::io::Result<()> {
        match self.since_resync {
            None => self.adopt(),
            Some(_) => Ok(()),
        }
    }

    /// Room for `bytes` that leaves `spare` free, if the disk has it as it is.
    pub(crate) fn claim_free(cache: &Arc<Mutex<Self>>, bytes: u64, spare: u64) -> Option<Room> {
        let mut held = cache.lock().expect("preserved cache poisoned");
        let fits = held.has_room(bytes.saturating_add(spare)).is_ok();
        fits.then(|| held.claim_room(bytes))
    }

    /// Room for a clone of `bytes` that leaves `spare` free, if the disk has it or the
    /// cache can give it. Cells that open at once do not count on the same bytes.
    pub(crate) async fn claim(
        cache: &Arc<Mutex<Self>>,
        bytes: u64,
        spare: u64,
    ) -> std::io::Result<Option<Room>> {
        if let Some(room) = Self::claim_free(cache, bytes, spare) {
            return Ok(Some(room));
        }
        let need = bytes.saturating_add(spare);
        let cache = cache.clone();
        let make_room = move || {
            let mut held = cache.lock().expect("preserved cache poisoned");
            Ok(match held.make_room(need)? {
                true => Some(held.claim_room(bytes)),
                false => None,
            })
        };
        let made = crate::asyncrt::blocking(make_room).await;
        made.map_err(std::io::Error::other)?
    }

    /// Record a snapshot this process just created.
    ///
    /// The size and mtime are read from the file rather than assumed: `rename`
    /// carries the original modification time, so stamping "now" here would
    /// quietly reorder the LRU against what the filesystem actually holds.
    pub(crate) fn insert_with(
        &mut self,
        path: PathBuf,
        end: Option<crate::chain_end::ChainEnd>,
        cut: Option<Cut>,
    ) -> std::io::Result<()> {
        if let Some(cut) = &cut {
            let bytes = cut.memory_bytes();
            if bytes > self.parts_memory {
                self.forget(&path);
                return self.filesystem.remove_file(&path);
            }
            self.make_room_in_memory(bytes);
        }
        self.left.remove(&path);
        let meta = match self.filesystem.metadata(&path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Reactivation can consume the renamed snapshot before this
                // bookkeeping call gets the cache lock. The absent path has no
                // bytes to account, and an older entry for the same path is now
                // stale.
                self.forget(&path);
                return Ok(());
            }
            Err(error) => {
                // The renamed snapshot exists, but this process cannot account
                // for its size. Force the next prune to rebuild the complete
                // index instead of treating the current byte total as truth.
                self.since_resync = None;
                return Err(error);
            }
        };
        let entry = cache_entry(&meta);
        let file = (meta.modified_unix_millis, meta.len);
        self.left.insert(path.clone(), Left { file, end, cut });
        if let Some(previous) = self.entries.insert(path, entry) {
            self.bytes = self.bytes.saturating_sub(previous.bytes);
        }
        self.bytes = self.bytes.saturating_add(entry.bytes);
        Ok(())
    }

    /// Give parts up, the one that sleeps the longest first, until another cut of so many
    /// bytes fits.
    fn make_room_in_memory(&mut self, bytes: u64) {
        loop {
            let parts = self.left.iter().filter_map(|(path, left)| {
                let cut = left.cut.as_ref()?;
                Some((left.file.0, path, cut.memory_bytes()))
            });
            let held: u64 = parts.clone().map(|(_, _, bytes)| bytes).sum();
            let oldest = parts.min().map(|(_, path, _)| path.clone());
            let Some(oldest) = oldest.filter(|_| held + bytes > self.parts_memory) else {
                return;
            };
            self.give_up(&oldest);
        }
    }

    /// Move the part at `path` to `live`, if it is there and is the one that a close of
    /// this process left. Any other one is garbage and goes. The cache can give the file
    /// up at any time before, so the caller holds the lock from the look to the move.
    pub(crate) fn take_part(
        &mut self,
        path: &std::path::Path,
        live: &std::path::Path,
    ) -> std::io::Result<Option<(crate::chain_end::ChainEnd, Cut)>> {
        let end = self.end(path);
        let cut = self.left.get(path).and_then(|left| left.cut.clone());
        let part = end.zip(cut);
        let moved = match &part {
            Some(_) => self.filesystem.rename(path, live),
            None => self.filesystem.remove_file(path),
        };
        match moved {
            Ok(()) => {
                self.forget(path);
                Ok(part)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.forget(path);
                Ok(None)
            }
            Err(error) if part.is_some() => Err(error),
            Err(_) => Ok(None),
        }
    }

    /// Delete what closes of this process left below `directory`, except at `kept`.
    pub(crate) fn delete_below(
        &mut self,
        directory: &std::path::Path,
        kept: impl Fn(&std::path::Path) -> bool,
    ) {
        let below = self.left.range(directory.to_path_buf()..);
        let below = below.take_while(|(path, _)| path.starts_with(directory));
        let gone: Vec<_> = below
            .map(|(path, _)| path.clone())
            .filter(|path| !kept(path))
            .collect();
        for path in gone {
            self.give_up(&path);
        }
    }

    /// Delete a file that a close of this process left. No later epoch uses it, whether
    /// that succeeds or not.
    fn give_up(&mut self, path: &std::path::Path) {
        match self.filesystem.remove_file(path) {
            Ok(()) => self.forget(path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => self.forget(path),
            // It is garbage that still takes room, until a prune can remove it.
            Err(_) => drop(self.left.remove(path)),
        }
    }

    /// Drop a snapshot that has been consumed or deleted.
    pub(crate) fn forget(&mut self, path: &std::path::Path) {
        self.left.remove(path);
        if let Some(entry) = self.entries.remove(path) {
            self.bytes = self.bytes.saturating_sub(entry.bytes);
        }
    }

    /// Whether a close of this process left another file at the path than the one that
    /// is there. Of what an earlier process left nothing is known.
    pub(crate) fn changed(&self, path: &std::path::Path) -> bool {
        self.left.get(path).is_some_and(|left| {
            let now = self.filesystem.metadata(path);
            !now.is_ok_and(|now| (now.modified_unix_millis, now.len) == left.file)
        })
    }

    /// Where the chain of a snapshot ends. `None` when no close of this process
    /// proved it, or when the file is not the one that this close left.
    pub(crate) fn end(&self, path: &std::path::Path) -> Option<crate::chain_end::ChainEnd> {
        let end = self.left.get(path)?.end.clone()?;
        (!self.changed(path)).then_some(end)
    }

    /// Bring the cache under `max_bytes`, returning (kept, evicted, bytes).
    ///
    /// Answers without touching the filesystem whenever the cache already
    /// fits, which is the steady state.
    pub(crate) fn prune(&mut self, max_bytes: u64) -> std::io::Result<(usize, usize, u64)> {
        let mut first_error = None;
        match self.since_resync {
            // First prune of the process: adopt whatever a previous process
            // left behind. The walk rebuilds from ground truth, so anything
            // inserted before now is corrected rather than double-counted.
            None | Some(RESYNC_EVERY..) => {
                if let Err(error) = self.adopt() {
                    // Adoption is transactional, so its failure leaves only
                    // entries that this process inserted or a prior complete
                    // scan installed. Deleting any such cache entry is safe.
                    // Continue from that known lower bound, then report that
                    // the complete on-disk accounting remains unavailable.
                    first_error = Some(error);
                }
            }
            Some(count) => self.since_resync = Some(count + 1),
        }
        let (evicted, error) = self.shrink(max_bytes);
        match first_error.or(error) {
            Some(error) => Err(error),
            None => Ok((self.entries.len(), evicted, self.bytes)),
        }
    }

    /// Delete known snapshots until they fit `max_bytes`. Returns how many went, and the
    /// first error.
    fn shrink(&mut self, max_bytes: u64) -> (usize, Option<std::io::Error>) {
        let mut first_error = None;
        let mut evicted = 0;
        if self.bytes <= max_bytes {
            return (evicted, first_error);
        }
        let mut failed_paths = std::collections::BTreeSet::new();
        loop {
            // A failed deletion remains part of the byte total and is pinned
            // for this invocation. Replan the unfailed entries against the
            // remaining budget, so a failed planned victim makes another LRU
            // entry eligible instead of stopping progress above the ceiling.
            let mut pinned_bytes = 0_u64;
            let mut paths = Vec::new();
            let mut entries = Vec::new();
            for (path, entry) in &self.entries {
                if failed_paths.contains(path) {
                    pinned_bytes = pinned_bytes.saturating_add(entry.bytes);
                } else {
                    paths.push(path.clone());
                    entries.push(*entry);
                }
            }
            let remaining_budget = max_bytes.saturating_sub(pinned_bytes);
            let plan = celld_logic::cache::plan_eviction(&entries, remaining_budget);
            if plan.is_empty() {
                break;
            }
            for index in plan {
                match self.filesystem.remove_file(&paths[index]) {
                    Ok(()) => {
                        self.forget(&paths[index]);
                        evicted += 1;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        self.forget(&paths[index]);
                        evicted += 1;
                    }
                    Err(error) => {
                        // Keep the failed entry and its bytes in the inventory.
                        // Excluding it from later plans guarantees termination,
                        // while replanning gives every remaining entry a chance
                        // to restore the known index to its byte ceiling.
                        failed_paths.insert(paths[index].clone());
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                }
            }
        }
        (evicted, first_error)
    }

    /// Read one directory for an adoption without treating an aggregated
    /// `NotFound` as an empty directory.
    ///
    /// A queued descendant can disappear after its parent was read, which is a
    /// complete observation of that now-absent subtree. The direct backend can
    /// also aggregate one vanished entry into the directory-level result. If
    /// the directory still exists, retry once and then propagate the error so
    /// the caller retains its known index instead of under-counting the
    /// directory. A missing watch root is always an error because a first-start
    /// scan cannot infer a complete inventory from it.
    fn read_adoption_directory(
        &self,
        watch: &std::path::Path,
        directory: &std::path::Path,
    ) -> std::io::Result<Option<Vec<celld_ltx::HostDirEntry>>> {
        for attempt in 0..=1 {
            match self.filesystem.read_dir(directory) {
                Ok(entries) => return Ok(Some(entries)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    match self.filesystem.metadata(directory) {
                        Err(confirm) if confirm.kind() == std::io::ErrorKind::NotFound => {
                            if directory == watch {
                                return Err(error);
                            }
                            return Ok(None);
                        }
                        Ok(metadata) if metadata.is_dir && attempt == 0 => continue,
                        Ok(_) => return Err(error),
                        Err(confirm) => return Err(confirm),
                    }
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("the bounded directory retry returned from every branch")
    }

    /// Read the preserved snapshots off disk and replace the index with them.
    ///
    /// The only walk left, and it runs once per process plus a periodic
    /// resync. `file_type` answers the recursion question from the directory
    /// entry itself, so a `stat` is spent only on the files that are actually
    /// candidates -- the live databases, their WALs, their shared-memory
    /// indexes and the meta directories are skipped on their names.
    fn adopt(&mut self) -> std::io::Result<()> {
        let watch = self.disk.watch.clone();
        let watch = watch.as_path();
        let mut entries = std::collections::BTreeMap::new();
        let mut bytes = 0_u64;
        let mut stack = vec![watch.to_path_buf()];
        while let Some(directory) = stack.pop() {
            let Some(read) = self.read_adoption_directory(watch, &directory)? else {
                continue;
            };
            for item in read {
                let path = item.path;
                if item.is_dir {
                    stack.push(path);
                    continue;
                }
                if !is_snapshot(&path) {
                    continue;
                }
                let meta = match self.filesystem.metadata(&path) {
                    Ok(meta) => meta,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        // Reactivation or stale-live pruning removed this path
                        // after the directory read. It is absent from the final
                        // cache image, so skipping it preserves complete
                        // accounting.
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                let entry = cache_entry(&meta);
                bytes = bytes.saturating_add(entry.bytes);
                entries.insert(path, entry);
            }
        }
        self.left.retain(|path, _| entries.contains_key(path));
        self.entries = entries;
        self.bytes = bytes;
        self.since_resync = Some(0);
        Ok(())
    }
}

/// Copy a live database into a standalone snapshot. SQLite's backup API
/// includes committed WAL state without checkpointing or interfering with the
/// replicator's ownership of the WAL.
pub(crate) fn sqlite_snapshot(
    source: &std::path::Path,
    destination: &std::path::Path,
    vfs: Option<&str>,
) -> anyhow::Result<()> {
    {
        let open = |path: &std::path::Path, flags, role| {
            #[cfg(celld_internal_tests)]
            {
                match vfs {
                    Some(vfs) => crate::fault::with_connection_role(role, || {
                        Connection::open_with_flags_and_vfs(path, flags, vfs)
                    }),
                    None => Connection::open_with_flags(path, flags),
                }
            }
            #[cfg(not(celld_internal_tests))]
            {
                let _ = role;
                debug_assert!(vfs.is_none());
                Connection::open_with_flags(path, flags)
            }
        };
        let source = open(
            source,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            "sqlite_snapshot_source",
        )?;
        let mut destination = open(
            destination,
            rusqlite::OpenFlags::default(),
            "sqlite_snapshot_destination",
        )?;
        let backup = rusqlite::backup::Backup::new(&source, &mut destination)?;
        backup.run_to_completion(64, Duration::from_millis(5), None)?;
    }
    Ok(())
}

#[cfg(celld_internal_tests)]
#[doc(hidden)]
pub fn sqlite_snapshot_on_vfs_for_test(
    source: &std::path::Path,
    destination: &std::path::Path,
    vfs: &str,
) -> anyhow::Result<()> {
    sqlite_snapshot(source, destination, Some(vfs))
}
