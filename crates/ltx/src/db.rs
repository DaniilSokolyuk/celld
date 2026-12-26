//! db.rs — SQLite database lifecycle: WAL-mode setup, the long-running read-lock
//! checkpoint takeover, the WAL→LTX capture loop, and manual checkpointing.
//! Ported from litestream@v0.5.11 `db.go`.
//!
//! The highest-risk interaction is a long-running read transaction with a manual
//! `PRAGMA wal_checkpoint`, so the implementation uses independently tested steps.
//!
//! ## Async/blocking shape
//! `rusqlite::Connection` is `!Sync` and a `rusqlite::Transaction` borrows its
//! `Connection`. Rather than thread a borrow across `.await`, this module keeps
//! the capture API **synchronous** and owns the connection directly: the
//! long-running read transaction is held with raw `BEGIN`/`ROLLBACK` SQL plus a
//! `read_lock_held` flag — exactly as Go does (`acquireReadLock` runs `BEGIN` +
//! `SELECT COUNT(1)`, db.go:956-976; `releaseReadLock` rolls back, db.go:979-992).
//! `Replica` drives `sync()` and `checkpoint()` from a blocking context
//! (`spawn_blocking` or a dedicated DB thread). This sidesteps the !Sync/borrow
//! problem entirely and makes the idempotent-release behavior (issue #934) a
//! trivial flag check.
//!
//! ## What this implements (the functional capture path)
//! - `open`/`init`: WAL-mode DSN, `wal_autocheckpoint(0)`, control tables, read
//!   page size, acquire the read lock, ensure the WAL has ≥1 frame.
//! - `acquire_read_lock`/`release_read_lock`: the checkpoint takeover; release is
//!   idempotent (db.go:979-992 / issue #934).
//! - `sync` → `verify` → `sync_inner` → `write_ltx_from_wal`/`write_ltx_from_db`:
//!   diff the real WAL against the last LTX position and write the next L0 LTX
//!   file (`db.go:1517-1723`), with atomic tmp→rename and the pos cache.
//! - `verify`: the snapshot-on-continuity-break branch lattice
//!   (`db.go:1296-1436`), including the issue #900 / #927 edge cases.
//! - `checkpoint`/`exec_checkpoint`: release→`PRAGMA wal_checkpoint(<mode>)`→
//!   re-acquire (`db.go:1875-1919`) and the two-phase WAL-restart handling
//!   (`db.go:1808-1873`).
//! - `checkpoint_if_needed`: the 3-tier policy + the three anti-feedback flags
//!   (`synced_since_checkpoint`/`whole_wal`/`last_synced_wal_offset`,
//!   issues #896/#927/#997).
//! - Litestream #1292 / celld #150: seal passive checkpoints with a writer
//!   barrier, retain database-growth pages, and snapshot truncate boundaries.
//! - `crc64`, `pos` (cached + `LTXError` mapping), `reset_local_state`,
//!   `snapshot_to_writer`.
//!
//! ## Deferred work outside the functional path
//! - `setPersistWAL` (the `unsafe` `sqlite3_file_control(SQLITE_FCNTL_PERSIST_WAL)`
//!   FFI): only matters when *all* connections close and SQLite
//!   would delete the WAL; the capture path keeps its own connection open.
//! - The background monitor loop, `ensure_exists`, `sync_status`, `sync_and_wait`,
//!   retention, and retry behavior are not implemented.
//! - A `loom` model of the lock protocol.

use crate::capture::{decode, write_atomic, WalPages};
use crate::error::{new_ltx_error, Error, Result};
use crate::ltx::{self, lock_pgno, Crc64};
use crate::wal::{WalError, WalIndex, WalReader, WAL_INDEX_REGION};
use crate::{
    ltx_file_path, ltx_level_dir, Pos, CHECKPOINT_MODE_PASSIVE, CHECKPOINT_MODE_RESTART,
    CHECKPOINT_MODE_TRUNCATE, META_DIR_SUFFIX, TXID, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE,
};
use rusqlite::ffi;
use rusqlite::Connection;
use rusqlite::OpenFlags;
use std::ffi::c_int;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Maps a `rusqlite::Error` into the crate error type.
fn sql_err(e: rusqlite::Error) -> Error {
    Error::Other(Box::new(e))
}

/// Stop SQLite from allocating 20 pages for each connection in advance.
///
/// libsqlite3-sys 0.28 set `SQLITE_ENABLE_MEMORY_MANAGEMENT`, which turned
/// this allocation off, and 0.40 does not. The first page that a connection
/// reads then takes 87 KiB. A resident cell has three connections, most of
/// them idle on one or two pages, so its SQLite memory grew from 94 to 355 KiB.
///
/// The setting belongs to the process, and SQLite takes it only before the
/// first connection opens.
pub fn disable_page_preallocation() -> Result<()> {
    // SAFETY: the option takes a buffer, a page size and a page count, and
    // SQLite refuses the call when it is already initialized.
    let result = unsafe {
        ffi::sqlite3_config(
            ffi::SQLITE_CONFIG_PAGECACHE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            0 as c_int,
            0 as c_int,
        )
    };
    if result != ffi::SQLITE_OK {
        return Err(Error::Other(
            format!("disable SQLite page preallocation failed: {result}").into(),
        ));
    }
    Ok(())
}

fn disable_lookaside(conn: &Connection) -> Result<()> {
    crate::sql_stack::guard();
    // SQLite's default lookaside arena reserves 48 KiB for each connection.
    // Every resident cell owns both connections below, so the unused arenas
    // repeat a fixed cost at fleet density. LTX prepares a fixed, small SQL
    // vocabulary, and the measured durable-write throughput stays flat when
    // general allocations replace these arenas.
    //
    // SAFETY: the caller passes a newly opened connection before its first
    // SQLite operation, so no lookaside slot can be in use.
    let result = unsafe {
        ffi::sqlite3_db_config(
            conn.handle(),
            ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            0,
            0,
        )
    };
    if result != ffi::SQLITE_OK {
        return Err(Error::Other(
            format!("disable SQLite lookaside failed: {result}").into(),
        ));
    }
    Ok(())
}

/// SQLite checkpoint mode. Replaces Go's stringly-typed `mode` param; `Display`
/// interpolates straight into `PRAGMA wal_checkpoint(<mode>)` (db.go:1905), so it
/// must render exactly `PASSIVE`/`FULL`/`RESTART`/`TRUNCATE`.
///
/// Ported from litestream@v0.5.11 litestream.go:22-28. RESTART was removed from
/// automatic use (issue #724) but is still callable (`crc64` forces it), so all
/// four variants are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Non-blocking checkpoint; skips if there are active transactions.
    Passive,
    /// Like RESTART but does not block new transactions before flushing.
    Full,
    /// Blocks new transactions, flushes, and restarts the WAL.
    Restart,
    /// Like RESTART plus truncates the WAL file to zero length.
    Truncate,
}

/// The three columns of `PRAGMA wal_checkpoint`: whether a lock stopped the
/// checkpoint, the frames in the WAL, and the frames backfilled.
#[derive(Clone, Copy, Debug)]
struct CheckpointPragma {
    busy: i64,
    wal_frames: i64,
    backfilled: i64,
}

impl std::fmt::Display for CheckpointMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            CheckpointMode::Passive => CHECKPOINT_MODE_PASSIVE,
            CheckpointMode::Full => crate::CHECKPOINT_MODE_FULL,
            CheckpointMode::Restart => CHECKPOINT_MODE_RESTART,
            CheckpointMode::Truncate => CHECKPOINT_MODE_TRUNCATE,
        };
        f.write_str(s)
    }
}

/// `verify()`'s decision result (db.go:1509-1515).
#[derive(Debug, Clone, Default)]
struct SyncInfo {
    /// End of the previous LTX read (byte offset into the WAL).
    offset: i64,
    salt1: u32,
    salt2: u32,
    /// Database page count recorded by the previous LTX file.
    prev_commit: u32,
    /// If true, a full snapshot is required.
    snapshotting: bool,
    /// Reason for the snapshot, for logging and diagnostics.
    reason: String,
}

/// A TRUNCATE checkpoint ends in a boundary image of the whole database, so it is
/// the last resort for a WAL that no PASSIVE checkpoint could restart. The WAL has
/// to outgrow this many pages (4 MiB at 4 KiB) and the database itself.
const MIN_TRUNCATE_PAGES: u32 = 1024;

/// A SQLite database managed for replication.
///
/// Owns the connection (WAL mode, auto-checkpoint disabled) so litestream — not
/// SQLite — decides when the WAL is checkpointed, and holds the long-running read
/// transaction that takes over checkpointing.
///
/// Ported from `DB` (db.go:64-198). The synchronous `!Sync` connection stays on
/// the thread that drives it.
/// What `verify` reads back from the last L0 this instance wrote: the
/// header fields, plus the final consumed WAL frame's page. The ported
/// check decodes the whole L0 and searches its pages for that frame; the
/// L0's entry for the final frame's page IS that frame (page-map keeps
/// the last write per page, and nothing follows the final frame), so
/// comparing against the cached frame answers the same question — and a
/// spurious mismatch only forces a snapshot, the safe direction.
fn snapshot_reason_code(reason: &str) -> u8 {
    match reason {
        "" => 1, // first sync leaves the default reason empty
        "wal truncated by another process" => 2,
        "wal header salt reset, snapshotting" => 3,
        "last page does not exist in last ltx file, wal overwritten by another process" => 4,
        "full or restart checkpoint detected, snapshotting" => 5,
        "checkpoint boundary snapshot" => 6,
        _ => 7,
    }
}

#[derive(Clone, Debug)]
struct LastL0Header {
    wal_offset: i64,
    wal_size: i64,
    wal_salt1: u32,
    wal_salt2: u32,
    commit: u32,
    final_pgno: u32,
    final_page: Vec<u8>,
}

/// The end of a WAL of which every frame is captured and in the database file.
///
/// SQLite begins a WAL anew when all of it is in the database. Usually that is the work
/// of our own checkpoint, which captures first. But a checkpoint without the write lock
/// also moves commits that came after the capture, and one that found the lock taken
/// goes on without it, whatever its mode. A WAL that begins anew after that has these
/// commits in no transaction file, and nothing in it tells: the last captured frame can
/// still be in its place. So the capture goes on in a new WAL only when it follows this
/// one directly, and takes every page otherwise (litestream@db5db08).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WholeWal {
    txid: TXID,
    offset: i64,
}

/// What [`Db::scan_wal`] found.
enum Scanned {
    Wal(std::result::Result<WalPages, WalError>),
    /// The WAL begins anew, and the last capture had all of the old one.
    Nothing,
    /// The WAL is not the one that the last capture read, and it can have missed some.
    StartedOver,
}

/// Per-phase wall time of one `Db::sync` call, in microseconds.
#[derive(Clone, Copy, Debug, Default)]
pub struct SyncTiming {
    /// Control-table self-heal and WAL existence checks.
    pub prepare_us: u64,
    /// The two halves of `prepare_us`: the schema-version pragma (plus
    /// the DDL when it fires) and the WAL existence stat, so a field
    /// inflation names its syscall.
    pub schema_check_us: u64,
    pub wal_exists_us: u64,
    /// `verify`: the WAL scan and continuity validation.
    pub verify_us: u64,
    /// `sync_inner` minus the fsync: WAL page reads, LTX encode, the file
    /// write and rename.
    pub encode_write_us: u64,
    /// The sub-phases of `encode_write_us`, so a field inflation names its
    /// line instead of hiding in the aggregate: position resolution, the
    /// WAL read (tail or full), page-map plus page collection, the LTX
    /// encode, and the file write-and-rename.
    pub pos_us: u64,
    pub wal_read_us: u64,
    pub map_collect_us: u64,
    pub ltx_encode_us: u64,
    pub file_write_us: u64,
    /// The WAL length seen by this call, for scaling.
    pub wal_len_bytes: u64,
    /// True when this call snapshotted (the full-database path).
    pub snapshot: bool,
    /// Which WAL read ran: 0 valid tail, 1 full because snapshotting, 2 valid
    /// prefix because the offset sat at the WAL start, 3 full because the
    /// bounded read fell back. `wal_read_bytes` is what that read actually
    /// transferred, including a bounded probe past the valid checksum chain.
    pub wal_read_kind: u8,
    pub wal_read_bytes: u64,
    /// The bytes the sync allocated to hold what it read: the tail plus the
    /// header on the tail path, the file otherwise.
    pub wal_image_bytes: u64,
    /// Which verify branch forced the snapshot: 0 none, 1 first sync,
    /// 2 wal truncated by another process, 3 salt reset, 4 last page
    /// missing from the last L0, 5 full or restart checkpoint detected,
    /// 6 checkpoint boundary, 7 other.
    pub snapshot_reason: u8,
    /// The cut file's fsync (zero under lazy capture).
    pub fsync_us: u64,
    /// `checkpoint_if_needed`: SQLite's checkpoint, including its own
    /// writes and fsyncs through the SQLite VFS.
    pub checkpoint_us: u64,
    /// One when this call ran a checkpoint pragma or swallowed its busy
    /// error, else zero. Counters rather than flags, so the round ledger
    /// sums them across cells like every other field here. A Queue soak
    /// showed 14% of checkpoint rounds repeating on the next round with only
    /// the sealing frame captured, and `checkpoint_us` alone could not say
    /// whether the backfill was short, the pragma was busy, or the sealing
    /// write failed to restart the WAL.
    pub checkpoint_runs: u64,
    /// The frames the WAL held when the pragma ran and the frames it had
    /// backfilled when it returned: `PRAGMA wal_checkpoint`'s second and
    /// third columns. Equal for a complete backfill; a shortfall names a
    /// reader that pinned the WAL.
    pub checkpoint_wal_frames: u64,
    pub checkpoint_backfilled: u64,
    /// One when the pragma reported a lock it could not take (its first
    /// column), and one when the checkpoint path failed with `SQLITE_BUSY`
    /// and the sync swallowed the error.
    pub checkpoint_busy: u64,
    pub checkpoint_busy_errors: u64,
    /// One when the WAL header changed across the sealing write, so the
    /// logical WAL restarted at its header.
    pub checkpoint_restarts: u64,
}

/// Hears of the progress of a capture: the transaction, and how far it is.
pub type Progress = std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>;

/// What is written counts for more than what is read before that.
pub const WRITTEN: u64 = 1 << 62;

pub struct Db {
    host: crate::LtxHost,
    /// Hears how far the capture of a transaction is ([`Db::on_progress`]).
    progress: Option<Progress>,
    path: PathBuf,
    meta_path: PathBuf,
    /// Main connection: writes, PRAGMAs, checkpoints, page-size reads.
    conn: Connection,
    /// Dedicated connection that holds the long-running read transaction.
    ///
    /// Go's `db.db` is a `*sql.DB` **connection pool**: the read lock (`db.rtx`)
    /// lives on one pooled connection while every other `db.db.Exec` grabs a
    /// *different* connection from the pool. A single `rusqlite::Connection`
    /// cannot do that — an `INSERT` issued on the same connection that holds the
    /// read transaction would be buffered in that transaction and not flushed to
    /// the WAL (it would not write a fresh WAL page after a TRUNCATE checkpoint).
    /// So the read lock gets its own connection, mirroring the pool's separation.
    rtx_conn: Connection,
    page_size: u32,

    /// `true` while the long-running read transaction is open (db.go:70 `rtx`).
    /// We track a flag rather than holding a borrowing `rusqlite::Transaction`.
    read_lock_held: bool,

    /// The capture that had every commit when a checkpoint had moved the whole WAL into
    /// the database. Only from there may the WAL begin anew and the next capture go on
    /// from its header. See [`WholeWal`].
    whole_wal: Option<WholeWal>,

    /// The last `sync` call's per-phase wall time. Telemetry only: the
    /// closed-book capture ledger reads it; nothing branches on it.
    last_sync_timing: SyncTiming,

    // ── Tunables (db.go:131-197) ────────────────────────────────────────────
    /// PASSIVE checkpoint threshold, in pages (db.go:34 default 1000).
    pub min_checkpoint_page_n: u32,
    /// TRUNCATE checkpoint threshold, in pages; 0 disables (db.go:35 default).
    pub truncate_page_n: u32,
    /// Time-based PASSIVE checkpoint interval; 0 disables (db.go:32 default 60s).
    pub checkpoint_interval: Duration,
    /// Busy timeout for SQLite locks (db.go:33 default 1s).
    pub busy_timeout: Duration,

    // ── Anti-feedback-loop bookkeeping (issues #896/#927/#997) ──────────────
    /// True once data has synced since the last checkpoint (#896, db.go:80).
    synced_since_checkpoint: bool,
    /// Logical end of WAL content after the last sync = `WALOffset + WALSize`
    /// from the last LTX (#997, db.go:96). Used for checkpoint thresholds
    /// instead of file size (stale post-checkpoint frames inflate file size).
    last_synced_wal_offset: i64,
    /// The database's page count as the last capture saw it, for the
    /// truncate guard: a second stat per sync would break the syscall
    /// ledger, and the capture already read the size.
    last_db_pages: u32,
    /// Logical WAL offset through which the last checkpoint backfilled the
    /// database, in the current WAL's coordinates; `WAL_HEADER_SIZE` after
    /// a restart and 0 before any checkpoint. The passive threshold counts
    /// frames appended past this point. The port compared the whole logical
    /// size, which re-fired the checkpoint on every sync after a checkpoint
    /// whose sealing write could not restart the WAL: the backfilled frames
    /// kept counting, so a Queue owner paid a writer barrier, a sealing
    /// write, and a fresh LTX per round until a restart succeeded.
    checkpointed_wal_offset: i64,
    /// The size of the WAL when a TRUNCATE of the policy was last refused, until the WAL
    /// begins anew. The next one waits until the WAL has grown by its threshold again.
    refused_truncate_at: Option<i64>,
    /// Whether a RESTART or TRUNCATE waits for the reads that are open.
    waits_for_readers: bool,
    /// The schema version `ensure_control_tables` last verified. The
    /// self-heal exists for a swept `sqlite_schema`, and any sweep bumps
    /// SQLite's schema version, so an unchanged version proves the tables
    /// still stand without re-running DDL through the parser every capture
    /// (~0.8 ms per sync in the 2026-08-25 closed-book ledger).
    verified_schema_version: Option<i64>,
    /// The header fields of the last L0 this instance wrote, keyed by its
    /// TXID. `verify` needs exactly these to place the next incremental
    /// read; re-reading the whole L0 file to parse its header cost more
    /// than the header is long. A miss (restore, compaction, reopen)
    /// falls back to the file.
    last_l0_header: Option<(TXID, LastL0Header)>,

    /// Cached L0 position; `None` = invalid (db.go:106-109).
    pos_cache: Option<Pos>,
    /// The L0 level directory exists: created on the first cut (or after a
    /// `NotFound` on a later one), not probed with `mkdir` on every sync.
    l0_dir_ready: bool,
    /// The WAL, opened once. Every sync used to open it three times and stat
    /// it five; each was a path walk on a directory the node fsyncs thousands
    /// of times a second. See [`Db::with_wal_file`].
    wal_file: Option<crate::HostFile>,
    /// Last L0 `FileInfo` (db.go:99-102; only L0 is tracked in the one-shot).
    max_l0_file_info: Option<ltx::FileInfo>,
    /// The database is as the caller opened it ([`Db::open_unwritten`]), and what its
    /// first commit goes on from.
    unwritten: Option<Option<Continuation>>,
}

/// The chain that a database goes on with, once somebody writes to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Continuation {
    /// The transaction of the marker, the one after the last of the chain.
    pub txid: TXID,
    /// The pages of the database at the end of the chain.
    pub commit: u32,
    /// The epoch whose objects end there.
    pub source: u64,
}

/// DDL for the replication control tables managed inside each database:
/// `_litestream_seq` forces WAL writes when empty; `_litestream_lock` forces
/// a write lock during sync (db.go:857-864). The text is byte-visible:
/// `sqlite_schema` stores it verbatim in a replicated page, so it must stay
/// character-identical to litestream's, and one copy serves every creation
/// site.
const CONTROL_TABLES_DDL: &str =
    "CREATE TABLE IF NOT EXISTS _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);\
     CREATE TABLE IF NOT EXISTS _litestream_lock (id INTEGER);";

/// True for exactly the two control tables above, compared without case the
/// way SQLite compares identifiers. Application-facing paths (deleteAll
/// sweeps, the SQL authorizer) must exempt these names, so the predicate
/// lives here with the tables. Exact names, not a `_litestream_` prefix:
/// ltx is a port of a pinned litestream, and workerd reserves only `_cf_`,
/// so any other name stays reachable by application SQL.
pub fn is_control_table(name: &str) -> bool {
    name.eq_ignore_ascii_case("_litestream_seq") || name.eq_ignore_ascii_case("_litestream_lock")
}

impl Db {
    /// Default minimum-checkpoint page count (`DefaultMinCheckpointPageN`,
    /// db.go:34).
    pub const DEFAULT_MIN_CHECKPOINT_PAGE_N: u32 = 1000;
    /// Default truncate page count (`DefaultTruncatePageN`, db.go:35).
    pub const DEFAULT_TRUNCATE_PAGE_N: u32 = 121_359;

    /// Default checkpoint interval (`DefaultCheckpointInterval`, db.go:32).
    pub const DEFAULT_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(60);
    /// Default busy timeout (`DefaultBusyTimeout`, db.go:33).
    pub const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(1);

    /// Opens and initializes the database with litestream's WAL-mode setup and
    /// acquires the long-running read lock.
    ///
    /// The host must complete this call successfully before opening any
    /// other SQLite connection that can write to this database. After a
    /// crash, an earlier write can hide a torn WAL header, so resumed capture
    /// can skip new commits when existing LTX files retain the previous
    /// capture position. An incomplete recovery checkpoint returns an error,
    /// including when another connection keeps the checkpoint busy.
    ///
    /// Ported from `DB.init` (db.go:795-911) — the connection-setup half plus the
    /// read-lock acquire and `ensureWALExists`.
    pub fn open(path: impl AsRef<Path>) -> Result<Db> {
        Self::open_with_host(path, crate::LtxHost::default())
    }

    /// Opens the database with an injected clock and executor host.
    ///
    /// This call must succeed before another writer opens the database.
    /// See [`Db::open`] for the startup ordering requirement.
    pub fn open_with_host(path: impl AsRef<Path>, host: crate::LtxHost) -> Result<Db> {
        Self::open_with_host_and_optional_vfs(path, host, None, None)
    }

    /// Opens a database whose content the replica has already. As long as nobody
    /// commits to it, a capture finds nothing and the position stays 0.
    ///
    /// [`Self::open`] writes to `_litestream_seq` when there is no WAL, as Litestream
    /// does (`ensureWALExists`, db.go): its `verify` reads the salts of a WAL header. So
    /// each open was a transaction, and in an epoch of its own an image of the whole
    /// database. Here the WAL is empty until the first commit, and that begins it.
    ///
    /// The first capture after a commit is an image, or with `goes_on` a marker and the
    /// changes ([`Self::seed_continuation`]).
    ///
    /// This is safe because the read lock is taken here, before anybody else can write.
    /// Under a reader of an empty WAL, SQLite moves no frame into the database and does
    /// not begin the WAL anew (`WAL_READ_LOCK(0)`, wal.c). So a commit stays visible in
    /// the WAL until a capture has seen it.
    pub fn open_unwritten(
        path: impl AsRef<Path>,
        host: crate::LtxHost,
        vfs: Option<&str>,
        goes_on: Option<Continuation>,
    ) -> Result<Db> {
        Self::open_with_host_and_optional_vfs(path, host, vfs, Some(goes_on))
    }

    /// Opens both managed connections through a named SQLite VFS. Used by the
    /// fault-injection VFS in tests and by paged restore's fault-in VFS.
    ///
    /// This call must succeed before another writer opens the database.
    /// See [`Db::open`] for the startup ordering requirement.
    pub fn open_with_host_and_vfs(
        path: impl AsRef<Path>,
        host: crate::LtxHost,
        vfs: &str,
    ) -> Result<Db> {
        Self::open_with_host_and_optional_vfs(path, host, Some(vfs), None)
    }

    fn open_with_host_and_optional_vfs(
        path: impl AsRef<Path>,
        host: crate::LtxHost,
        vfs: Option<&str>,
        unwritten: Option<Option<Continuation>>,
    ) -> Result<Db> {
        let path = path.as_ref().to_path_buf();
        let meta_path = Self::meta_path_for(&path);

        let open = |path: &Path| match vfs {
            Some(vfs) => crate::paged_vfs::connect(path, OpenFlags::default(), vfs),
            None => Connection::open(path),
        };
        let conn = open(&path).map_err(sql_err)?;
        disable_lookaside(&conn)?;
        // Cap the page cache at 64 KiB; SQLite's default (-2000) lets each
        // connection grow to 2 MiB, and every resident cell owns this
        // connection, so the default repeats a dead-weight cost at fleet
        // density. The connection only runs PRAGMAs, the sealing write to
        // the control tables, and checkpoints, and a checkpoint streams WAL
        // frames into the database without revisiting pages, so a larger
        // cache buys no reuse. 16 default-size pages still cover the
        // control tables and their schema pages.
        conn.pragma_update(None, "cache_size", -64)
            .map_err(sql_err)?;

        // DSN pragmas: busy_timeout + wal_autocheckpoint(0) (db.go:818).
        // autocheckpoint MUST be 0 because litestream owns checkpointing.
        // Per-connection, not per-file: the cell's own writer
        // connection keeps SQLite's default 1000-page autocheckpoint, which
        // is safe because this connection's long-running read transaction
        // pins a WAL read mark, so a PASSIVE checkpoint elsewhere can
        // backfill but never reset or truncate the WAL under the reader.
        conn.busy_timeout(Self::DEFAULT_BUSY_TIMEOUT)
            .map_err(sql_err)?;
        conn.pragma_update(None, "wal_autocheckpoint", 0)
            .map_err(sql_err)?;

        // Enable WAL; SQLite returns the new mode on success (db.go:849-853).
        let mode: String = conn
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .map_err(sql_err)?;
        if mode != "wal" {
            return Err(Error::Other(
                format!("enable wal failed, mode={mode:?}").into(),
            ));
        }

        // Dedicated read-lock connection (mirrors a second pooled connection).
        let rtx_conn = open(&path).map_err(sql_err)?;
        disable_lookaside(&rtx_conn)?;
        // This connection runs one tiny read to take the read lock and then
        // idles for the whole residency, so SQLite's default page-cache limit
        // (-2000 = up to 2 MiB) is dead weight repeated per resident cell.
        // Cap it at a few pages; no user query or checkpoint runs here, so a
        // smaller cache cannot slow either path.
        rtx_conn
            .pragma_update(None, "cache_size", -16)
            .map_err(sql_err)?;
        rtx_conn
            .busy_timeout(Self::DEFAULT_BUSY_TIMEOUT)
            .map_err(sql_err)?;

        let mut db = Db {
            host,
            progress: None,
            path,
            meta_path,
            conn,
            rtx_conn,
            page_size: 0,
            read_lock_held: false,
            whole_wal: None,
            last_sync_timing: SyncTiming::default(),
            min_checkpoint_page_n: Self::DEFAULT_MIN_CHECKPOINT_PAGE_N,
            truncate_page_n: Self::DEFAULT_TRUNCATE_PAGE_N,
            checkpoint_interval: Self::DEFAULT_CHECKPOINT_INTERVAL,
            busy_timeout: Self::DEFAULT_BUSY_TIMEOUT,
            synced_since_checkpoint: false,
            last_synced_wal_offset: 0,
            last_db_pages: 0,
            checkpointed_wal_offset: 0,
            refused_truncate_at: None,
            waits_for_readers: true,
            verified_schema_version: None,
            last_l0_header: None,
            pos_cache: None,
            l0_dir_ready: false,
            wal_file: None,
            max_l0_file_info: None,
            unwritten,
        };

        // Recover before any DDL can rewrite a torn header with reused salts,
        // and before our long-lived reader can block the checkpoint.
        db.recover_wal_header()?;
        db.conn.execute_batch(CONTROL_TABLES_DDL).map_err(sql_err)?;

        // Start the long-running read transaction (db.go:867-871).
        db.acquire_read_lock()?;

        // Read page size (db.go:874-878).
        let page_size: i64 = db
            .conn
            .query_row("PRAGMA page_size", [], |r| r.get(0))
            .map_err(sql_err)?;
        if page_size <= 0 {
            return Err(Error::Other(
                format!("invalid db page size: {page_size}").into(),
            ));
        }
        // Validated > 0 above; SQLite page sizes are <= 65536.
        db.page_size = page_size as u32;

        // Ensure the meta directory exists (db.go:880-883).
        db.host.create_dir_all(&db.meta_path)?;

        // Clear crash-leftover temp files (db.go:576).
        remove_tmp_files(&db.host, &db.meta_path)?;

        // An earlier transaction here is no database that nobody wrote to.
        if db.unwritten.is_some() && db.pos()?.txid != TXID(0) {
            db.unwritten = None;
        }
        // Ensure the WAL has at least one frame (db.go:886-888).
        if !db.is_unwritten()? {
            db.ensure_wal_exists()?;
        }

        Ok(db)
    }

    // ── Paths ──────────────────────────────────────────────────────────────

    /// Computes the litestream meta-directory path (`.<file>-litestream`) for a
    /// database file path, without opening it. Public so a host can locate (e.g.
    /// to wipe, during a hard recovery) the meta dir of a database it no longer
    /// has an open [`Db`] handle for. Mirrors `DB.MetaPath` (db.go:292) at the
    /// path level.
    pub fn meta_path_for_path(path: impl AsRef<Path>) -> PathBuf {
        Self::meta_path_for(path.as_ref())
    }

    fn meta_path_for(path: &Path) -> PathBuf {
        // Go: filepath.Join(dir, "."+file+MetaDirSuffix) (db.go:206).
        let dir = path.parent();
        let file = path.file_name().map(|s| s.to_owned()).unwrap_or_default();
        let mut name = std::ffi::OsString::from(".");
        name.push(&file);
        name.push(META_DIR_SUFFIX);
        match dir {
            Some(d) if !d.as_os_str().is_empty() => d.join(name),
            _ => PathBuf::from(name),
        }
    }

    /// The database file path. Ported from `DB.Path` (db.go:275).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Path to the litestream meta directory (`.<file>-litestream`).
    /// Ported from `DB.MetaPath` (db.go:292).
    pub fn meta_path(&self) -> &Path {
        &self.meta_path
    }

    /// Path to SQLite's WAL sidecar file (`<db>-wal`).
    /// Ported from `DB.WALPath` (db.go:287-289).
    pub fn wal_path(&self) -> PathBuf {
        let mut s = self.path.clone().into_os_string();
        s.push("-wal");
        PathBuf::from(s)
    }

    /// Root LTX directory (`<meta>/ltx`). Ported from `DB.LTXDir` (db.go:302).
    fn ltx_dir(&self) -> String {
        crate::ltx_dir(&self.meta_path.to_string_lossy())
    }

    /// LTX level sub-directory. Ported from `DB.LTXLevelDir` (db.go:332).
    fn ltx_level_dir(&self, level: u32) -> String {
        ltx_level_dir(&self.meta_path.to_string_lossy(), level)
    }

    /// Local path of a single LTX file. Ported from `DB.LTXPath` (db.go:338).
    ///
    /// `pub` so the [`crate::replica::Replica`] can read the local L0 LTX files
    /// the capture loop wrote and upload them (the Go exported `DB.LTXPath`,
    /// used by `Replica.uploadLTXFile`, replica.go:183).
    pub fn ltx_path(&self, level: u32, min_txid: TXID, max_txid: TXID) -> String {
        ltx_file_path(&self.meta_path.to_string_lossy(), level, min_txid, max_txid)
    }

    /// Reads one local LTX file through the host filesystem.
    pub fn read_ltx_file(&self, level: u32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>> {
        let path = self.ltx_path(level, min_txid, max_txid);
        Ok(self.host.read(Path::new(&path))?)
    }

    /// Tell `progress` how far each capture is: the transaction, and a number that grows
    /// while its pages are found in the WAL and then written. A capture that begins anew
    /// begins with small numbers again.
    pub fn on_progress(&mut self, progress: Progress) {
        self.progress = Some(progress);
    }

    fn moved(&self, txid: TXID, amount: u64) {
        if let Some(progress) = &self.progress {
            progress(txid.0, amount);
        }
    }

    /// The same file, open and not read, with its length.
    pub fn open_ltx_file(
        &self,
        level: u32,
        min_txid: TXID,
        max_txid: TXID,
    ) -> Result<(crate::HostFile, u64)> {
        let path = self.ltx_path(level, min_txid, max_txid);
        let mut file = self.host.open(Path::new(&path))?;
        let length = file.file_len()?;
        Ok((file, length))
    }

    pub fn host(&self) -> &crate::LtxHost {
        &self.host
    }

    /// The SQLite page size, in bytes. Ported from `DB.PageSize` (db.go:445).
    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    // ── Read-lock takeover (checkpoint prevention) ─────────────────────────

    /// Begins a long-running read transaction to prevent external checkpoints.
    ///
    /// Ported from `acquireReadLock` (db.go:956-976): `BEGIN` then `SELECT
    /// COUNT(1) FROM _litestream_seq` to obtain the SHARED read lock. Held with
    /// raw SQL + a flag instead of a borrowing `rusqlite::Transaction` (see
    /// module docs). Idempotent: a no-op if already held.
    fn acquire_read_lock(&mut self) -> Result<()> {
        if self.read_lock_held {
            return Ok(());
        }
        self.rtx_conn
            .prepare_cached("BEGIN")
            .and_then(|mut statement| statement.execute([]))
            .map_err(sql_err)?;
        // Execute a read query to obtain the read lock. On failure, roll back.
        if let Err(e) = self
            .rtx_conn
            .query_row("SELECT COUNT(1) FROM _litestream_seq", [], |r| {
                r.get::<_, i64>(0)
            })
        {
            let _ = self.rtx_conn.execute_batch("ROLLBACK");
            return Err(sql_err(e));
        }
        self.read_lock_held = true;
        Ok(())
    }

    /// Rolls back the long-running read transaction.
    ///
    /// Ported from `releaseReadLock` (db.go:979-992). Uses the `rollback` helper
    /// semantics: a "no transaction is active" / "already rolled back" error is
    /// swallowed (issue #934) — a double release must return
    /// `Ok(())`. The `read_lock_held` flag is cleared regardless.
    fn release_read_lock(&mut self) -> Result<()> {
        if !self.read_lock_held {
            return Ok(());
        }
        self.read_lock_held = false;
        rollback(&self.rtx_conn)
    }

    // ── WAL bootstrap ──────────────────────────────────────────────────────

    /// Recreates the control tables if they are missing. They are created at
    /// open, but an application-level sweep of `sqlite_schema` can drop them
    /// (they do not carry the protected `_cf_` prefix); `CREATE TABLE IF NOT
    /// EXISTS` on an existing table is a no-op, so this is safe to run on
    /// every capture.
    fn ensure_control_tables(&mut self) -> Result<()> {
        // A swept control table is a schema change, and every schema change
        // bumps SQLite's schema version — so an unchanged version proves
        // the last verification still holds and the DDL (a full parse and
        // execute per statement) can be skipped on the hot capture path.
        // Through the statement cache: this guard runs on every sync, and a
        // fresh `PRAGMA` per sync was one SQL compilation per capture on the
        // fleet profile.
        let version: i64 = self
            .conn
            .prepare_cached("PRAGMA schema_version")
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .map_err(sql_err)?;
        if self.verified_schema_version == Some(version) {
            return Ok(());
        }
        self.conn
            .execute_batch(CONTROL_TABLES_DDL)
            .map_err(sql_err)?;
        let verified: i64 = self
            .conn
            .prepare_cached("PRAGMA schema_version")
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .map_err(sql_err)?;
        self.verified_schema_version = Some(verified);
        Ok(())
    }

    /// Runs `op` on the held WAL handle, opening it on first use. A WAL that
    /// SQLite recreated, or that a truncation shortened under a read, surfaces
    /// as `NotFound` or `UnexpectedEof`; the handle is dropped and `op` runs
    /// once more on a fresh open, so a stale handle costs one retry, never a
    /// wrong answer. Any other error also drops the handle.
    fn with_wal_file<T>(
        &mut self,
        op: impl Fn(&mut crate::HostFile) -> std::io::Result<T>,
    ) -> std::io::Result<T> {
        let mut attempt = 0;
        loop {
            if self.wal_file.is_none() {
                self.wal_file = Some(self.host.open(&self.wal_path())?);
            }
            let file = self.wal_file.as_mut().expect("opened above");
            match op(file) {
                Ok(value) => return Ok(value),
                Err(error) => {
                    self.wal_file = None;
                    let retry = attempt == 0
                        && matches!(
                            error.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                        );
                    if !retry {
                        return Err(error);
                    }
                    attempt += 1;
                }
            }
        }
    }

    /// The 32-byte WAL header through the held handle (`readWALHeader`,
    /// litestream.go:138-148: an error if the file is missing or short).
    fn wal_header_bytes(&mut self) -> Result<[u8; WAL_HEADER_SIZE]> {
        let bytes = self.with_wal_file(|file| file.read_exact_at(0, WAL_HEADER_SIZE))?;
        Ok(bytes
            .try_into()
            .expect("the exact read has the header size"))
    }

    /// `n` bytes at `offset` of the WAL through the held handle
    /// (`readWALFileAt`, litestream.go:152-166: a short read is an error).
    fn wal_bytes_at(&mut self, offset: i64, n: i64) -> Result<Vec<u8>> {
        Ok(self.with_wal_file(|file| file.read_exact_at(offset as u64, n as usize))?)
    }

    /// Resets a WAL with an invalid header checksum before initialization writes.
    fn recover_wal_header(&mut self) -> Result<()> {
        let header = match self.wal_header_bytes() {
            Ok(header) => header,
            // The later ensure_wal_exists call initializes missing or
            // short WALs. Other I/O errors must remain visible to the caller.
            Err(Error::Io(error))
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                return Ok(())
            }
            Err(error) => return Err(error),
        };
        match WalReader::new(&header) {
            Ok(_) => return Ok(()),
            Err(WalError::Eof) => {}
            // SQLite rejects invalid magic before copying the salts or nCkpt.
            // With nCkpt still zero, its next write chooses fresh salts, so
            // verify detects the new generation without this checkpoint.
            // Capture still rejects the invalid header until that write.
            Err(WalError::InvalidMagic(_)) => return Ok(()),
            // SQLite normally rejects an unsupported version while enabling
            // WAL; keep any remaining header-reader errors visible.
            Err(error) => return Err(error.into()),
        }

        // The host must open capture before other SQLite writers. After a
        // crash, an earlier write can reuse salts and hide the torn header.
        // SQLite rejects the torn WAL contents but retains the header's
        // salts and checkpoint sequence. A bootstrap write alone can reuse
        // those salts. The stale tail then lets an existing LTX cursor skip
        // new commits. SQLite's TRUNCATE checkpoint changes the salts and
        // removes that tail even if this process stops before its first
        // capture. No volatile recovery flag can protect that gap.
        // If control-table DDL is a no-op, ensure_wal_exists supplies the
        // first write in the new generation.
        // Only open checks the header, so live syncs keep their cheap check.
        let checkpoint = self.run_checkpoint_pragma(CheckpointMode::Truncate)?;
        if checkpoint.busy != 0 {
            // A busy checkpoint leaves recovery incomplete, so opening must fail.
            return Err(sql_err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::SQLITE_BUSY),
                Some("torn WAL recovery checkpoint is busy".to_string()),
            )));
        }
        Ok(())
    }

    /// Ensures the real WAL exists and has a header.
    ///
    /// Ported from `ensureWALExists` (db.go:1199-1209): exit early if the WAL
    /// header is present; otherwise force a write to `_litestream_seq`.
    fn ensure_wal_exists(&mut self) -> Result<()> {
        if self.wal_file_size()? >= WAL_HEADER_SIZE as i64 {
            return Ok(());
        }
        self.conn
            .execute_batch(
                "INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) \
                 ON CONFLICT (id) DO UPDATE SET seq = seq + 1",
            )
            .map_err(sql_err)?;
        Ok(())
    }

    /// Has nobody committed to this database since [`Self::open_unwritten`]? The first
    /// time that somebody has, the chain goes on here, before the commit is captured.
    pub fn is_unwritten(&mut self) -> Result<bool> {
        let Some(goes_on) = self.unwritten else {
            return Ok(false);
        };
        // The frames that SQLite counts have a commit. Those that a large transaction
        // leaves when it is rolled back do not count, and the next one writes over them.
        if self.wal_index()?.is_some_and(|index| index.frames == 0) {
            return Ok(true);
        }
        // Of a VFS without an index nobody knows, and the marker needs a WAL.
        self.ensure_wal_exists()?;
        if let Some(goes_on) = goes_on {
            self.seed_continuation(goes_on.txid, goes_on.commit, goes_on.source)?;
        }
        self.unwritten = None;
        Ok(false)
    }

    /// Size of the WAL file in bytes, 0 if absent. Ported from `walFileSize`
    /// (db.go:1183-1191).
    fn wal_file_size(&mut self) -> Result<i64> {
        match self.with_wal_file(|file| file.file_len()) {
            Ok(len) => Ok(len as i64),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// The size of the database in bytes, with the pages that are in the WAL.
    pub fn database_size(&self) -> Result<u64> {
        let pages: i64 = self
            .conn
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .map_err(sql_err)?;
        Ok(pages as u64 * u64::from(self.page_size))
    }

    /// The last captured transaction and the pages of the database after it, if the
    /// next [`Self::sync`] would find no commit past that capture. Then the main file
    /// is that state as soon as SQLite has moved the WAL into it. A checkpoint can end
    /// in a write to a control table that only the next sync captures, so ask, and do
    /// not assume it. Frames of a transaction that was rolled back are no commit.
    pub fn captured_to_the_end(&mut self) -> Result<Option<(TXID, u32)>> {
        let end = self.end_of_capture()?;
        Ok(end.map(|(txid, info)| (txid, info.prev_commit)))
    }

    fn end_of_capture(&mut self) -> Result<Option<(TXID, SyncInfo)>> {
        if self.is_unwritten()? {
            // The file that stays open tells the close of a commit that comes after this.
            self.wal_file_size()?;
            let pages = self.database_size()? / u64::from(self.page_size);
            let info = SyncInfo {
                prev_commit: pages as u32,
                ..Default::default()
            };
            return Ok(Some((TXID(0), info)));
        }
        let txid = self.pos()?.txid;
        if txid == TXID(0) {
            return Ok(None);
        }
        let info = self.verify()?;
        if info.snapshotting {
            return Ok(None);
        }
        let page_size = self.page_size;
        let file = self.wal_file.as_mut().expect("`verify` read the WAL");
        if commit_after(file, &info, page_size)? {
            return Ok(None);
        }
        Ok(Some((txid, info)))
    }

    /// The size of the main database file in bytes, 0 if absent.
    fn db_file_size(&self) -> Result<i64> {
        match self.host.metadata(&self.path) {
            Ok(md) => Ok(md.len as i64),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    // ── Position ───────────────────────────────────────────────────────────

    /// The highest `(min,max)` TXID pair in the L0 directory, `(0,0)` if none.
    /// Ported from `DB.MaxLTX` (db.go:363-380).
    fn max_ltx(&self) -> Result<(TXID, TXID)> {
        let dir = self.ltx_level_dir(0);
        let entries = match self.host.read_dir(Path::new(&dir)) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((TXID(0), TXID(0))),
            Err(e) => return Err(e.into()),
        };
        let mut min_txid = TXID(0);
        let mut max_txid = TXID(0);
        for ent in entries {
            let name = ent.file_name;
            let name = name.to_string_lossy();
            if let Ok((mn, mx)) = ltx::parse_filename(&name) {
                if mx > max_txid {
                    min_txid = mn;
                    max_txid = mx;
                }
            }
        }
        Ok((min_txid, max_txid))
    }

    /// The local L0 files whose transactions are all at or below `through`,
    /// oldest first. Takes the metadata path instead of a `Db`, so that the
    /// caller can list a large directory without the lock that guards the `Db`.
    pub fn l0_files_through(
        host: &crate::LtxHost,
        meta_path: &Path,
        through: TXID,
    ) -> Result<Vec<PathBuf>> {
        let dir = ltx_level_dir(&meta_path.to_string_lossy(), 0);
        let entries = match host.read_dir(Path::new(&dir)) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut files: Vec<(TXID, PathBuf)> = entries
            .into_iter()
            .filter_map(|entry| {
                let (_, max) = ltx::parse_filename(&entry.file_name.to_string_lossy()).ok()?;
                (max <= through).then_some((max, entry.path))
            })
            .collect();
        files.sort_unstable();
        Ok(files.into_iter().map(|(_, path)| path).collect())
    }

    /// The current replication position (cached; recomputed from the max L0 file).
    ///
    /// Ported from `DB.Pos` (db.go:392-425). Wraps fs/decode failures in
    /// `LTXError` (db.go:412,418).
    pub fn pos(&mut self) -> Result<Pos> {
        if let Some(p) = self.pos_cache {
            return Ok(p);
        }

        let (min_txid, max_txid) = self.max_ltx()?;
        if min_txid == TXID(0) {
            return Ok(Pos::ZERO); // no replication yet
        }

        let ltx_path = self.ltx_path(0, min_txid, max_txid);
        let failed = |action: &str, error: Error| {
            Error::Ltx(Box::new(new_ltx_error(
                action, &ltx_path, 0, min_txid.0, max_txid.0, error,
            )))
        };
        let file = (self.host.open(Path::new(&ltx_path))).map_err(|e| failed("open", e.into()))?;
        let (header, trailer) = match decode(file, |_, _| ()) {
            Ok(decoded) => decoded,
            // The disk did not give the file, which says nothing about its content.
            Err(e @ Error::Io(_)) => return Err(failed("open", e)),
            // Decode/verify failure indicates corruption (db.go:417-419).
            Err(_) => return Err(failed("verify", Error::LTXCorrupted)),
        };

        let pos = Pos::new(header.max_txid, trailer.post_apply_checksum);
        self.pos_cache = Some(pos);
        Ok(pos)
    }

    /// Clears the cached position so the next `pos()` recomputes from disk.
    /// Ported from `invalidatePosCache` (db.go:430-434).
    fn invalidate_pos_cache(&mut self) {
        self.pos_cache = None;
    }

    /// Removes local LTX files, forcing a fresh snapshot on the next sync.
    /// Ported from `DB.ResetLocalState` (db.go:309-328).
    pub fn reset_local_state(&mut self) -> Result<()> {
        match self.host.remove_dir_all(Path::new(&self.ltx_dir())) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.max_l0_file_info = None;
        self.invalidate_pos_cache();
        Ok(())
    }

    /// Clears the local L0 directory and seeds it with a single baseline L0 LTX
    /// file (`data` for the `min_txid`..`max_txid` range), atomically. The next
    /// [`Db::sync`] then sees the baseline does not match the real WAL and writes
    /// a fresh snapshot at the current database state.
    ///
    /// This is the file-writing tail of `checkDatabaseBehindReplica`
    /// (db.go:1241-1293): clear L0, invalidate the pos cache, write the fetched
    /// remote L0 file to its local path via a temp-file + fsync + rename, then
    /// invalidate the cache again. The *detection* half (compare DB pos vs replica
    /// pos and fetch the bytes) lives on [`crate::replica::Replica`] because the
    /// synchronous `Db` has no `ReplicaClient` handle of its own. Used by
    /// [`crate::replica::Replica::check_database_behind_replica`] (issue #781).
    pub fn seed_l0_baseline(&mut self, min_txid: TXID, max_txid: TXID, data: &[u8]) -> Result<()> {
        // Clear local L0 files (db.go:1241-1249).
        let l0_dir = self.ltx_level_dir(0);
        match self.host.remove_dir_all(Path::new(&l0_dir)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.max_l0_file_info = None;
        self.invalidate_pos_cache();
        self.host.create_dir_all(Path::new(&l0_dir))?;

        // Write the baseline file atomically (db.go:1260-1286).
        let local_path = self.ltx_path(0, min_txid, max_txid);
        let tmp_path = format!("{local_path}.tmp");
        let _ = write_file_atomic(&self.host, &tmp_path, &local_path, data)?;
        self.last_l0_header = None;
        self.invalidate_pos_cache();
        Ok(())
    }

    /// Continues a chain at `txid`, whose database has `commit` pages: the
    /// next sync captures a delta at `txid + 1`, not the whole database. A
    /// zero-page L0 at `txid` is the local baseline verify reads back; its
    /// WAL fields name the start of the WAL as it stands, so the first
    /// capture begins at the WAL header. The WAL must exist, so this runs when the
    /// first commit is there ([`Self::is_unwritten`]). The baseline is a row like the
    /// ones after it, and goes with them to the followers and to the bucket: rows
    /// without it would say nothing of the chain below
    /// (CelldPersistencePaged.tla, `BreakNoMarker`).
    /// A whole-database opener is what a paged cell cannot afford: on the
    /// 2 GB fleet whale it took minutes through the fault path, the
    /// durability gate timed out, and every re-activation started it over.
    ///
    /// The marker names `source`, the epoch whose chain this one continues,
    /// in its header's `node_id`, which celld uses for nothing else. A
    /// restore links only that epoch below this one: a fenced owner's late
    /// snapshot can end at the same txid with other writes.
    fn seed_continuation(&mut self, txid: TXID, commit: u32, source: u64) -> Result<()> {
        let wal = self.wal_header_bytes()?;
        let header = ltx::Header {
            version: ltx::VERSION,
            flags: ltx::HEADER_FLAG_NO_CHECKSUM,
            page_size: self.page_size,
            commit,
            min_txid: txid,
            max_txid: txid,
            timestamp: self.host.now_unix_millis(),
            pre_apply_checksum: 0,
            wal_offset: WAL_HEADER_SIZE as i64,
            wal_size: 0,
            wal_salt1: be_u32(&wal[16..]),
            wal_salt2: be_u32(&wal[20..]),
            node_id: source,
        };
        let baseline = ltx::encode_file(&header, &[], 0)?;
        self.seed_l0_baseline(txid, txid, &baseline)
    }

    // ── Capture loop ───────────────────────────────────────────────────────

    /// Where one `sync` call's wall time went, phase by phase. The phases
    /// sum to the call's wall time minus only dispatch overhead, so a
    /// capture ledger built on this closes its books. `checkpoint_us` is
    /// SQLite's own checkpoint (its writes and fsyncs run through the
    /// SQLite VFS, invisible to the LTX host filesystem), measured here
    /// because no other layer can see it.
    pub fn last_sync_timing(&self) -> SyncTiming {
        self.last_sync_timing
    }

    /// Copies pending data from the WAL into the next L0 LTX file and applies
    /// the checkpoint policy.
    ///
    /// Ported from `DB.Sync` (db.go:994-1056). The public entry point of the
    /// capture loop. This function is synchronous as described in the module docs.
    pub fn sync(&mut self) -> Result<()> {
        #[cfg(debug_assertions)]
        self.hold_a_large_capture();
        self.sync_with_verify_hook(None)
    }

    /// Hold the capture of a WAL of 4 MiB or more until a file is there that
    /// `CELLD_TEST_PACKING_BARRIER` names, and say so in one beside it. A test shows with it
    /// what a node does while it packs a large transaction, which takes seconds only on a
    /// small node.
    #[cfg(debug_assertions)]
    #[allow(clippy::disallowed_methods)] // The files belong to the test and not to the node.
    fn hold_a_large_capture(&self) {
        let Some(barrier) = std::env::var_os("CELLD_TEST_PACKING_BARRIER") else {
            return;
        };
        let barrier = PathBuf::from(barrier);
        let large = std::fs::metadata(self.wal_path()).is_ok_and(|wal| wal.len() >= 4 << 20);
        while large && !barrier.exists() {
            let _ = std::fs::write(barrier.with_extension("held"), "");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// `sync` with an optional hook that runs between `verify` and the
    /// capture read — the window a concurrent WAL change would land in.
    /// Test-only through `internal::sync_with_verify_hook`; production
    /// passes `None`.
    fn sync_with_verify_hook(&mut self, hook: Option<Box<dyn FnOnce()>>) -> Result<()> {
        self.last_sync_timing = SyncTiming::default();
        let phase = crate::host::telemetry_us();
        // Self-heal: recreate the control tables if something swept them out
        // of `sqlite_schema` from under the replicator — without them every
        // capture fails until the database is reopened. A no-op when the
        // tables exist (no schema change, no WAL write).
        self.ensure_control_tables()?;
        let schema_done = crate::host::telemetry_us();
        self.last_sync_timing.schema_check_us = schema_done.saturating_sub(phase);

        // A checkpoint could not take it again. Whether the WAL began anew meanwhile, and
        // what was in it, is for `verify` to find.
        self.acquire_read_lock()?;

        if self.is_unwritten()? {
            return Ok(());
        }
        // Ensure the WAL has at least one frame (db.go:1017-1020).
        self.ensure_wal_exists()?;
        self.last_sync_timing.wal_exists_us =
            crate::host::telemetry_us().saturating_sub(schema_done);
        self.last_sync_timing.prepare_us = crate::host::telemetry_us().saturating_sub(phase);

        let (orig_wal_size, new_wal_size, synced) = self.verify_and_sync(hook)?;

        // Track that data was synced for time-based checkpoint decisions.
        if synced {
            self.synced_since_checkpoint = true;
        }

        let phase = crate::host::telemetry_us();
        self.checkpoint_if_needed(orig_wal_size, new_wal_size)?;
        self.last_sync_timing.checkpoint_us = crate::host::telemetry_us().saturating_sub(phase);

        // Recompute the cached position (kept for parity with db.go:1037-1041).
        let _ = self.pos()?;

        Ok(())
    }

    /// Verifies the last sync against the current WAL, then syncs.
    ///
    /// Ported from `DB.verifyAndSync` (db.go:1058-1090). Returns
    /// `(orig_wal_size, new_wal_size, synced)` where the sizes are the **logical**
    /// WAL offset (`WALOffset+WALSize` of the last LTX), not file size (#997).
    fn verify_and_sync(&mut self, between: Option<Box<dyn FnOnce()>>) -> Result<(i64, i64, bool)> {
        // Use the last synced WAL offset as the logical size for checkpoint
        // decisions; on the first sync fall back to file size (db.go:1062-1069).
        let mut orig_wal_size = self.last_synced_wal_offset;
        if orig_wal_size == 0 {
            orig_wal_size = self.wal_file_size()?;
        }

        let phase = crate::host::telemetry_us();
        let info = self.verify()?;
        self.last_sync_timing.verify_us = crate::host::telemetry_us().saturating_sub(phase);
        if let Some(between) = between {
            between();
        }
        let phase = crate::host::telemetry_us();
        let synced = self.sync_inner(info)?;
        self.last_sync_timing.encode_write_us = crate::host::telemetry_us()
            .saturating_sub(phase)
            .saturating_sub(self.last_sync_timing.fsync_us);

        let new_wal_size = self.last_synced_wal_offset;
        Ok((orig_wal_size, new_wal_size, synced))
    }

    /// Ensures the LTX state matches where it left off from the real WAL.
    ///
    /// Ported branch-for-branch from `DB.verify` (db.go:1296-1436).
    /// This is the snapshot-on-continuity-break brain — do not refactor for
    /// elegance on pass one.
    fn verify(&mut self) -> Result<SyncInfo> {
        let frame_size = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
        let mut info = SyncInfo {
            snapshotting: true,
            ..Default::default()
        };

        let pos = self.pos()?;
        if pos.txid == TXID(0) {
            info.offset = WAL_HEADER_SIZE as i64;
            return Ok(info); // first sync
        }

        // Determine the last WAL offset we saved from: the header of the
        // last L0 (db.go:1311-1326). This instance wrote that header one
        // sync ago, so the cache answers without re-reading the file; a
        // key miss (restore, compaction, reopen) reads and parses as the
        // port always did.
        let cache_hit = matches!(&self.last_l0_header, Some((txid, _)) if *txid == pos.txid);
        let (hdr, ltx_file) = if cache_hit {
            let (_, cached) = self.last_l0_header.as_ref().expect("matched above");
            (cached.clone(), None)
        } else {
            let ltx_path = self.ltx_path(0, pos.txid, pos.txid);
            let failed = |action: &str, error: Error| {
                Error::Ltx(Box::new(new_ltx_error(
                    action, &ltx_path, 0, pos.txid.0, pos.txid.0, error,
                )))
            };
            let mut ltx_file =
                (self.host.open(Path::new(&ltx_path))).map_err(|e| failed("open", e.into()))?;
            let parsed = match ltx_file.read_exact_at(0, ltx::HEADER_SIZE) {
                Ok(bytes) => ltx::Header::parse(&bytes),
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Err(Error::LTXCorrupted),
                Err(e) => return Err(failed("open", e.into())),
            }
            .map_err(|_| failed("decode", Error::LTXCorrupted))?;
            (
                LastL0Header {
                    wal_offset: parsed.wal_offset,
                    wal_size: parsed.wal_size,
                    wal_salt1: parsed.wal_salt1,
                    wal_salt2: parsed.wal_salt2,
                    commit: parsed.commit,
                    final_pgno: 0,
                    final_page: Vec::new(),
                },
                Some(ltx_file),
            )
        };
        info.offset = hdr.wal_offset + hdr.wal_size;
        info.salt1 = hdr.wal_salt1;
        info.salt2 = hdr.wal_salt2;
        info.prev_commit = hdr.commit;

        // SQLite counts the first salt up when it begins a WAL anew, so a WAL that came
        // and went in between shows.
        let wal_hdr = self.wal_header_bytes()?;
        let salt1 = be_u32(&wal_hdr[16..]);
        let salt2 = be_u32(&wal_hdr[20..]);
        let salt_match = salt1 == hdr.wal_salt1 && salt2 == hdr.wal_salt2;
        let truncated = info.offset > self.wal_file_size()?;
        if truncated || !salt_match {
            let captured = WholeWal {
                txid: pos.txid,
                offset: info.offset,
            };
            info.snapshotting =
                self.whole_wal != Some(captured) || salt1 != hdr.wal_salt1.wrapping_add(1);
            if info.snapshotting {
                info.reason = if truncated {
                    "wal truncated by another process".to_string()
                } else {
                    "wal header salt reset, snapshotting".to_string()
                };
            }
            info.offset = WAL_HEADER_SIZE as i64;
            info.salt1 = salt1;
            info.salt2 = salt2;
            return Ok(info);
        }

        // Edge case: LTX represents the start of the WAL (WALOffset=32, WALSize=0).
        // Handle this before computing prev_wal_offset to avoid underflow
        // (32 - 4120 = -4088). See issue #900 (db.go:1375-1383).
        if info.offset == WAL_HEADER_SIZE as i64 {
            info.snapshotting = false;
            return Ok(info);
        }

        // If the offset is at the start of the first page, we can't check the
        // previous page (db.go:1386-1399).
        let prev_wal_offset = info.offset - frame_size;
        if prev_wal_offset == WAL_HEADER_SIZE as i64 {
            info.snapshotting = false;
            return Ok(info);
        } else if prev_wal_offset < WAL_HEADER_SIZE as i64 {
            return Err(Error::Other(
                format!("prev WAL offset is less than the header size: {prev_wal_offset}").into(),
            ));
        }

        // If we can't verify the last page is in the last LTX file, snapshot.
        let last_page_match = match ltx_file {
            Some(file) => self
                .last_page_match(file, &hdr, prev_wal_offset, frame_size)
                .map_err(|error| match error {
                    // Like every other read of this file.
                    Error::Io(_) => Error::Ltx(Box::new(new_ltx_error(
                        "open",
                        self.ltx_path(0, pos.txid, pos.txid),
                        0,
                        pos.txid.0,
                        pos.txid.0,
                        error,
                    ))),
                    error => error,
                })?,
            None => self.last_page_match_cached(&hdr, prev_wal_offset, frame_size)?,
        };
        if !last_page_match {
            info.reason =
                "last page does not exist in last ltx file, wal overwritten by another process"
                    .to_string();
            return Ok(info);
        }

        info.snapshotting = false;
        Ok(info)
    }

    /// Checks whether the last page read in the WAL exists in the last LTX file.
    ///
    /// Ported from `DB.lastPageMatch` (db.go:1438-1475). Re-reads the last synced
    /// WAL frame and searches the last LTX file's pages for a matching
    /// `(pgno, data)` pair.
    fn last_page_match(
        &mut self,
        ltx_file: crate::HostFile,
        hdr: &LastL0Header,
        prev_wal_offset: i64,
        frame_size: i64,
    ) -> Result<bool> {
        if prev_wal_offset <= WAL_HEADER_SIZE as i64 {
            return Ok(false);
        }

        let frame = self.wal_bytes_at(prev_wal_offset, frame_size)?;
        let pgno = be_u32(&frame[0..]);
        let fsalt1 = be_u32(&frame[8..]);
        let fsalt2 = be_u32(&frame[12..]);
        let data = &frame[WAL_FRAME_HEADER_SIZE..];

        if fsalt1 != hdr.wal_salt1 || fsalt2 != hdr.wal_salt2 {
            return Ok(false);
        }

        // Verify the last WAL page exists, byte-for-byte, in the last LTX file.
        // Decode the full file and compare the decompressed page bytes.
        let mut found = false;
        decode(ltx_file, |p, page_data| {
            found |= p == pgno && page_data == data
        })
        .map_err(|e| match e {
            Error::Io(_) => e,
            _ => Error::LTXCorrupted,
        })?;
        Ok(found)
    }

    /// The cache-backed page check: compares the WAL frame at
    /// `prev_wal_offset` against the final frame the previous sync
    /// consumed. Equivalent to the ported search when the WAL is
    /// unchanged (the L0's entry for that page IS that frame), and
    /// strictly more conservative when it is not — a mismatch forces a
    /// snapshot, never an incremental read over rewritten history.
    fn last_page_match_cached(
        &mut self,
        hdr: &LastL0Header,
        prev_wal_offset: i64,
        frame_size: i64,
    ) -> Result<bool> {
        if prev_wal_offset <= WAL_HEADER_SIZE as i64 || hdr.final_page.is_empty() {
            return Ok(false);
        }
        let frame = self.wal_bytes_at(prev_wal_offset, frame_size)?;
        let pgno = be_u32(&frame[0..]);
        let fsalt1 = be_u32(&frame[8..]);
        let fsalt2 = be_u32(&frame[12..]);
        let data = &frame[WAL_FRAME_HEADER_SIZE..];
        Ok(fsalt1 == hdr.wal_salt1
            && fsalt2 == hdr.wal_salt2
            && pgno == hdr.final_pgno
            && data == hdr.final_page.as_slice())
    }

    /// Copies pending bytes from the real WAL into a new L0 LTX file.
    ///
    /// Ported from `DB.sync` (db.go:1517-1723). Returns `true` if an LTX file was
    /// written (there were new pages or we were snapshotting). Atomic
    /// tmp→fsync→rename with the pos cache + anti-feedback flags updated after.
    ///
    /// The capture reads the WAL twice ([`crate::capture`]). When the WAL started
    /// over in between, nothing of the first attempt stays, and the next one takes
    /// every page. A second `verify` could not tell what is missing: it finds the
    /// salts that the WAL has now, and not those of a WAL that came and went since.
    fn sync_inner(&mut self, mut info: SyncInfo) -> Result<bool> {
        for _ in 0..CAPTURE_ATTEMPTS {
            if let Some(written) = self.capture(&mut info)? {
                return Ok(written);
            }
            info.offset = WAL_HEADER_SIZE as i64;
            if !info.snapshotting {
                info.snapshotting = true;
                info.reason = "wal started over during the capture".to_string();
            }
        }
        Err(wal_changed().into())
    }

    /// One attempt of [`Self::sync_inner`]. `None` when the WAL changed under it.
    fn capture(&mut self, info: &mut SyncInfo) -> Result<Option<bool>> {
        let phase = crate::host::telemetry_us();
        if info.snapshotting {
            // An image needs every frame that is not in the database yet, also those
            // before the end of the last capture (litestream@6620cc3).
            info.offset = WAL_HEADER_SIZE as i64;
        }
        // A capture that starts at the WAL header reads a logical WAL with no
        // backfilled prefix: the first sync, a restart, or a boundary image.
        // The checkpoint trigger counts from the backfilled boundary, so it
        // must not carry an offset from the WAL that just ended, or the new
        // WAL would grow past that offset before its first checkpoint.
        if info.offset == WAL_HEADER_SIZE as i64 {
            self.checkpointed_wal_offset = WAL_HEADER_SIZE as i64;
            self.refused_truncate_at = None;
        }
        let pos = self.pos()?;
        let tx_id = TXID(pos.txid.0 + 1);
        let filename = self.ltx_path(0, tx_id, tx_id);

        let db_size = self.db_file_size()?;
        let mut commit = (db_size / self.page_size as i64) as u32;
        self.last_db_pages = commit;
        self.last_sync_timing.pos_us = crate::host::telemetry_us().saturating_sub(phase);
        let phase = crate::host::telemetry_us();

        // Read only the valid checksum chain, and on from `info.offset` when this is
        // not a snapshot. A passive or restart checkpoint can leave a large physical
        // suffix after SQLite restarts the logical WAL at its beginning, and reading
        // to the physical end made every capture read that stale suffix again.
        let from_header = info.snapshotting || info.offset == WAL_HEADER_SIZE as i64;
        self.last_sync_timing.wal_read_kind = match (info.snapshotting, from_header) {
            (true, _) => 1,
            (false, true) => 2,
            (false, false) => 0,
        };
        let resume = (info.offset != WAL_HEADER_SIZE as i64).then_some((
            info.offset,
            info.salt1,
            info.salt2,
        ));
        #[cfg(test)]
        capture_tests::before_the_first_pass(self);
        let scanned = match self.scan_wal(resume, info.snapshotting)? {
            Scanned::Wal(scanned) => scanned,
            Scanned::Nothing => return Ok(Some(false)),
            Scanned::StartedOver => return Ok(None),
        };
        let started_over = match &scanned {
            Ok(wal) => resume.is_none() && wal.salts != (info.salt1, info.salt2),
            Err(error) => matches!(error, WalError::PrevFrameMismatch),
        };
        if started_over && !info.snapshotting {
            // This is no longer the WAL that `verify` saw. Its last commits can be in
            // the database file by now and in no WAL, so what the new one has is not
            // all that is missing. Litestream reads on from the header here
            // (db.go:1565-1581), and a copy without those commits is damaged.
            return Ok(None);
        }
        let wal = scanned.map_err(Error::from)?;
        self.last_sync_timing.wal_read_us = crate::host::telemetry_us().saturating_sub(phase);
        self.last_sync_timing.wal_read_bytes = wal.read_bytes;
        self.last_sync_timing.wal_len_bytes = wal.file_len;
        self.last_sync_timing.wal_image_bytes = wal.window_bytes;
        self.last_sync_timing.snapshot = info.snapshotting;
        self.last_sync_timing.snapshot_reason = if info.snapshotting {
            snapshot_reason_code(&info.reason)
        } else {
            0
        };
        let phase = crate::host::telemetry_us();

        let max_offset = wal.end;
        if wal.commit > 0 {
            commit = wal.commit;
        }

        let sz = if max_offset > 0 {
            max_offset - info.offset
        } else {
            0
        };
        if sz < 0 {
            return Err(Error::Other(
                format!(
                    "wal size must be positive: sz={sz}, maxOffset={max_offset}, info.offset={}",
                    info.offset
                )
                .into(),
            ));
        }

        // Exit if there are no new WAL pages and we are not snapshotting
        // (db.go:1603-1607).
        if !info.snapshotting && sz == 0 {
            return Ok(Some(false));
        }

        let (rd_salt1, rd_salt2) = wal.salts;

        // The next verify reads the header of this file back, and the last frame that
        // it holds; keeping them is what spares it re-reading the file.
        let Some((final_pgno, final_page)) = self.with_wal_file(|file| wal.last(file))? else {
            return Ok(None);
        };
        let pgnos = if info.snapshotting {
            snapshot_page_numbers(self.page_size, commit)
        } else {
            wal_page_numbers(self.page_size, &wal, info.prev_commit, commit)
        };
        self.last_sync_timing.map_collect_us = crate::host::telemetry_us().saturating_sub(phase);
        let phase = crate::host::telemetry_us();

        let header = ltx::Header {
            version: ltx::VERSION,
            flags: ltx::HEADER_FLAG_NO_CHECKSUM,
            page_size: self.page_size,
            commit,
            min_txid: tx_id,
            max_txid: tx_id,
            timestamp: self.host.now_unix_millis(),
            pre_apply_checksum: 0,
            wal_offset: info.offset,
            wal_size: sz,
            wal_salt1: rd_salt1,
            wal_salt2: rd_salt2,
            node_id: 0,
        };

        // Encode the LTX file (with HeaderFlagNoChecksum, so post-apply is 0) into
        // its temporary name: tmp → fsync → rename (db.go:1609-1685).
        let tmp_filename = format!("{filename}.tmp");
        let (tmp_path, final_path) = (Path::new(&tmp_filename), Path::new(&filename));
        let parent = tmp_path.parent().map(Path::to_path_buf);
        if !self.l0_dir_ready {
            if let Some(parent) = &parent {
                self.host.create_dir_all(parent)?;
            }
            self.l0_dir_ready = true;
        }
        #[cfg(test)]
        capture_tests::between_the_passes(self);
        // The capture opened it, and the encoder reads the pages through it.
        let mut wal_file = match self.wal_file.take() {
            Some(file) => file,
            None => self.host.open(&self.wal_path())?,
        };
        let mut write = || {
            let written = |bytes| self.moved(tx_id, WRITTEN | bytes);
            write_atomic(&self.host, tmp_path, final_path, &written, |out| {
                let done = self.encode_pages(out, header, &mut wal_file, &wal, &pgnos)?;
                Ok(done.is_some())
            })
        };
        // On rename failure, clear the L0 cache + invalidate pos
        // (db.go:1680-1684); the error path below does that. A directory
        // that vanished under a ready flag is recreated once and the cut
        // retried, so the flag saves a `mkdir` per sync without trusting it.
        let written = match write() {
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                if let Some(parent) = &parent {
                    self.host.create_dir_all(parent)?;
                }
                write()?
            }
            other => other?,
        };
        let Some(written) = written else {
            return Ok(None);
        };
        self.moved(tx_id, u64::MAX);
        self.wal_file = Some(wal_file);
        #[cfg(test)]
        capture_tests::same_as_whole(self, info, &wal, &header, final_path);
        self.last_sync_timing.fsync_us = written.fsync_us;
        self.last_sync_timing.file_write_us = written.write_us;
        self.last_sync_timing.ltx_encode_us = (crate::host::telemetry_us().saturating_sub(phase))
            .saturating_sub(written.write_us)
            .saturating_sub(written.fsync_us);
        self.last_l0_header = Some((
            tx_id,
            LastL0Header {
                wal_offset: info.offset,
                wal_size: sz,
                wal_salt1: rd_salt1,
                wal_salt2: rd_salt2,
                commit,
                final_pgno,
                final_page,
            },
        ));

        // Update the L0 file-info cache and the cached position (db.go:1687-1702).
        self.max_l0_file_info = Some(ltx::FileInfo {
            level: 0,
            min_txid: tx_id,
            max_txid: tx_id,
            pre_apply_checksum: 0,
            post_apply_checksum: 0,
            size: written.size as i64,
            created_at: Some(system_time_from_unix_millis(self.host.now_unix_millis())),
        });
        // The encoder's post-apply pos: for a NoChecksum file the post-apply
        // checksum is 0; the position is (tx_id, 0).
        self.pos_cache = Some(Pos::new(tx_id, 0));

        // Track the logical end of WAL content for checkpoint decisions
        // (db.go:1704-1718, issues #997/#927).
        let final_offset = info.offset + sz;
        self.last_synced_wal_offset = final_offset;

        Ok(Some(true))
    }

    /// Scan the WAL up to the last commit that SQLite knows ([`WalIndex`]).
    fn scan_wal(&mut self, resume: Option<(i64, u32, u32)>, image: bool) -> Result<Scanned> {
        let frame_size = u64::from(self.page_size) + WAL_FRAME_HEADER_SIZE as u64;
        let end_of = |frames: u32| WAL_HEADER_SIZE as u64 + u64::from(frames) * frame_size;
        let txid = self.pos()?.txid;
        let progress = self.progress.clone();
        let found = move |offset| {
            if let Some(progress) = &progress {
                progress(txid.0 + 1, offset);
            }
        };
        let mut attempt = 0;
        loop {
            // First the index: a commit that comes after it waits for the next capture.
            let index = self.wal_index()?;
            let end = index.map(|index| end_of(index.frames));
            if let (Some((offset, salt1, salt2)), Some(index)) = (resume, index) {
                if index.salts != (salt1, salt2) {
                    // A commit begins the WAL anew, after `verify` or at this moment. If
                    // the last capture had all of the old one, nothing is missing, and
                    // that commit has a capture of its own.
                    let proved = self.whole_wal == Some(WholeWal { txid, offset })
                        && index.salts.0 == salt1.wrapping_add(1);
                    return Ok(match proved {
                        true => Scanned::Nothing,
                        false => Scanned::StartedOver,
                    });
                }
                if offset as u64 > end_of(index.frames) {
                    // The last capture has more than SQLite has.
                    return Ok(Scanned::StartedOver);
                }
            }
            let scanned = self.with_wal_file(|file| WalPages::scan(file, resume, end, &found))?;
            let other = match (&scanned, index) {
                (Ok(wal), Some(index)) => wal.salts != index.salts,
                (Err(WalError::PrevFrameMismatch), Some(_)) => true,
                _ => false,
            };
            if !other {
                return Ok(Scanned::Wal(scanned));
            }
            // The WAL started over during the scan, or a writer has changed the index and
            // not the header of the file yet. In between it takes the same mutex as in
            // `WalIndex::read`. When its write failed, the two stay apart until the next
            // one. The database file has everything then.
            attempt += 1;
            if attempt < 100 {
                std::thread::sleep(Duration::from_millis(attempt.min(10)));
            } else if image {
                let nothing = Some(WAL_HEADER_SIZE as u64);
                let scanned =
                    self.with_wal_file(|file| WalPages::scan(file, None, nothing, &found))?;
                return Ok(Scanned::Wal(scanned));
            } else {
                return Ok(Scanned::StartedOver);
            }
        }
    }

    /// The main database file of `conn`.
    fn main_file(&self) -> Result<*mut ffi::sqlite3_file> {
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        // SAFETY: `conn` is open, and FILE_POINTER hands out the main file,
        // which lives as long as the connection.
        let rc = unsafe {
            ffi::sqlite3_file_control(
                self.conn.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&mut file as *mut *mut ffi::sqlite3_file).cast(),
            )
        };
        if rc != ffi::SQLITE_OK || file.is_null() {
            return Err(std::io::Error::other("no main database file").into());
        }
        Ok(file)
    }

    /// The end of the WAL as SQLite knows it. `None` when the VFS has no shared memory.
    ///
    /// It comes from the mapping that `conn` has already. The `-shm` file itself must
    /// not be opened: closing it would drop the locks that this process has on it.
    fn wal_index(&self) -> Result<Option<WalIndex>> {
        let file = self.main_file()?;
        // SAFETY: `file` is the live main file.
        let methods = unsafe { &*(*file).pMethods };
        let Some(map) = methods.xShmMap.filter(|_| methods.iVersion >= 2) else {
            return Ok(None);
        };
        let mut region: *mut std::ffi::c_void = std::ptr::null_mut();
        // SAFETY: as above. SQLite asks for the region in the same way, with the same
        // size, and keeps it mapped as long as a connection has the WAL open.
        let rc = unsafe { map(file, 0, WAL_INDEX_REGION as c_int, 0, &mut region) };
        if rc != ffi::SQLITE_OK {
            return Err(sql_err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(rc),
                Some("map the wal-index".to_string()),
            )));
        }
        if region.is_null() {
            return Ok(None);
        }
        // SAFETY: the region is mapped, see above.
        match unsafe { WalIndex::read(region.cast()) } {
            Some(index) => Ok(Some(index)),
            None => Err(std::io::Error::other("the wal-index has no whole header").into()),
        }
    }

    /// Encodes `pgnos`, which ascend, one after the other: the newest version of each
    /// page, from the WAL or from the database. Returns the post-apply checksum, which
    /// a file without [`ltx::HEADER_FLAG_NO_CHECKSUM`] has, or `None` when the WAL is
    /// no longer the one that `wal` describes. What `out` has is then of no use.
    fn encode_pages<W: std::io::Write>(
        &self,
        out: &mut W,
        header: ltx::Header,
        wal_file: &mut crate::HostFile,
        wal: &WalPages,
        pgnos: &[u32],
    ) -> Result<Option<crate::Checksum>> {
        let tracked = header.flags & ltx::HEADER_FLAG_NO_CHECKSUM == 0;
        let mut rolling: crate::Checksum = if tracked { crate::CHECKSUM_FLAG } else { 0 };
        let mut encoder = crate::codec::Encoder::new_legacy(out);
        encoder.encode_header(header)?;
        let mut encode = |pgno: u32, data: &[u8]| {
            if tracked {
                rolling = crate::CHECKSUM_FLAG | (rolling ^ ltx::checksum_page(pgno, data));
            }
            encoder.encode_page(ltx::PageHeader { pgno, flags: 0 }, data)
        };
        let mut rest = pgnos;
        while let Some(&pgno) = rest.first() {
            let in_wal = wal.run(rest);
            if in_wal == 0 {
                encode(pgno, &self.read_db_page(pgno)?)?;
                rest = &rest[1..];
                continue;
            }
            let (run, behind) = rest.split_at(in_wal);
            let Some(pages) = wal.read(wal_file, run)? else {
                return Ok(None);
            };
            for (index, &pgno) in run.iter().enumerate() {
                encode(pgno, pages.page(index))?;
            }
            rest = behind;
        }
        encoder.close(rolling)?;
        Ok(Some(rolling))
    }

    /// Reads one page of the main database through the connection's VFS file,
    /// never through a host read of the path. A paged cell's file is a sparse
    /// cache of its cut, and the host read returned every unfaulted page as
    /// zeros: each paged epoch's opener snapshot shipped holes, and the next
    /// epoch restored a database whose integrity_check named every overflow
    /// chain (fleet, 2026-09-02). The VFS faults the page in instead.
    fn read_db_page(&self, pgno: u32) -> Result<Vec<u8>> {
        let file = self.main_file()?;
        let n = self.page_size as usize;
        let mut page = vec![0u8; n];
        let offset = i64::from(pgno - 1) * i64::from(self.page_size);
        // SAFETY: `file` is the live main file and `page` holds `n` bytes.
        let rc = unsafe {
            let read = (*(*file).pMethods).xRead.expect("xRead");
            read(file, page.as_mut_ptr().cast(), n as c_int, offset)
        };
        if rc != ffi::SQLITE_OK {
            return Err(sql_err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(rc),
                Some(format!("read page {pgno}: sqlite rc {rc}")),
            )));
        }
        Ok(page)
    }

    // ── Checkpointing ──────────────────────────────────────────────────────

    /// Performs a checkpoint based on the configured thresholds (3-tier policy).
    ///
    /// Ported from `DB.checkpointIfNeeded` (db.go:1092-1156). Checks
    /// in priority order: TruncatePageN (TRUNCATE, blocking) → MinCheckpointPageN
    /// (PASSIVE) → CheckpointInterval (PASSIVE, gated on `synced_since_checkpoint`).
    fn checkpoint_if_needed(&mut self, orig_wal_size: i64, new_wal_size: i64) -> Result<()> {
        if self.page_size == 0 {
            return Ok(());
        }

        // Priority 1: emergency TRUNCATE (blocking) on the *original* logical
        // size. A truncate ends in a boundary image of the whole database
        // (see `checkpoint`), which is read into memory, shipped to the
        // followers and uploaded. The WAL must therefore have grown past the
        // database: the image then costs at most what the WAL it replaces did,
        // and the chain stays within 2x of the writes. A fixed threshold made
        // every write of a large database pay an image, and the cells of a node
        // that fill their WALs at one pace pay theirs in the same second.
        // Below, a PASSIVE checkpoint restarts the WAL without an image.
        //
        // A read that stays open refuses it. The reader can be the object itself, whose next
        // write waits for the lock of this checkpoint, so waiting for it here ends nothing,
        // and it holds up all that wait for this capture. The PASSIVE below goes on
        // meanwhile, and once the read has ended it lets the next write begin the WAL anew.
        if self.truncate_page_n > 0 && self.checkpointed_wal_offset < new_wal_size {
            let threshold = (self.truncate_page_n)
                .max(MIN_TRUNCATE_PAGES)
                .max(self.last_db_pages);
            let threshold = calc_wal_size(self.page_size, threshold);
            let due_at = self.refused_truncate_at.map_or(0, |at| at + threshold);
            if orig_wal_size.min(new_wal_size) >= threshold.max(due_at) {
                self.checkpoint_unless_busy(CheckpointMode::Truncate)?;
                let took = &self.last_sync_timing;
                if took.checkpoint_busy + took.checkpoint_busy_errors > 0 {
                    self.refused_truncate_at = Some(new_wal_size);
                }
                return Ok(());
            }
        }

        // Priority 2: PASSIVE once the frames appended since the last
        // backfill reach the threshold. See `checkpointed_wal_offset` for why
        // this is not the whole logical size: a checkpoint whose sealing
        // write could not restart the WAL must cost one retry at the next
        // threshold, not a checkpoint per sync.
        let backfilled_through = self.checkpointed_wal_offset.clamp(
            WAL_HEADER_SIZE as i64,
            new_wal_size.max(WAL_HEADER_SIZE as i64),
        );
        let threshold =
            calc_wal_size(self.page_size, self.min_checkpoint_page_n) - WAL_HEADER_SIZE as i64;
        if new_wal_size - backfilled_through >= threshold {
            return self.checkpoint_unless_busy(CheckpointMode::Passive);
        }

        // Priority 3: time-based PASSIVE, gated on data synced since last
        // checkpoint (#896). Uses the DB-file mtime and a logical-size guard so an
        // idle DB does not spin LTX files (db.go:1133-1153).
        if self.checkpoint_interval > Duration::ZERO && self.synced_since_checkpoint {
            let elapsed = self.host.file_age(&self.path)?;
            if elapsed > self.checkpoint_interval && new_wal_size > calc_wal_size(self.page_size, 1)
            {
                return self.checkpoint_unless_busy(CheckpointMode::Passive);
            }
        }

        Ok(())
    }

    /// A checkpoint that the policy wants, and that can wait for the next capture when a
    /// long transaction has the write lock (db.go:1118-1124). The capture before it is
    /// complete, and its rows must not wait for the lock. Litestream gives the error of
    /// a TRUNCATE to its caller, whose capture then counts as failed.
    ///
    /// A TRUNCATE waits for no reader here. SQLite says so in the row of the PRAGMA and
    /// gives no error, and has moved what it could.
    fn checkpoint_unless_busy(&mut self, mode: CheckpointMode) -> Result<()> {
        self.waits_for_readers = false;
        let checkpoint = self.checkpoint(mode);
        self.waits_for_readers = true;
        match checkpoint {
            Ok(()) => Ok(()),
            Err(e) if is_sqlite_busy_error(&e) => {
                self.last_sync_timing.checkpoint_runs = 1;
                self.last_sync_timing.checkpoint_busy_errors = 1;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Performs a checkpoint on the WAL.
    ///
    /// Ported from `DB.Checkpoint`/`DB.checkpoint` (db.go:1801-1873).
    /// A passive checkpoint seals the WAL under a short writer barrier before
    /// it runs. If any checkpoint restarts the WAL, a post-checkpoint write lock
    /// protects either an incremental sync or a full boundary snapshot.
    ///
    /// The upstream `chkMu.TryLock` snapshot-vs-checkpoint gate is unnecessary in
    /// the synchronous `Db`. `&mut self` serializes `sync`, `checkpoint`, and
    /// `snapshot`, and one blocking thread owns the `Db`.
    pub fn checkpoint(&mut self, mode: CheckpointMode) -> Result<()> {
        self.checkpoint_with_passive_hooks(mode, None, None, None)
    }

    fn checkpoint_with_passive_hooks(
        &mut self,
        mode: CheckpointMode,
        passive_hook: Option<Box<dyn FnOnce() + Send>>,
        passive_unlocked_hook: Option<Box<dyn FnOnce() + Send>>,
        post_barrier_hook: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<()> {
        // Self-heal, as in `sync`: `checkpoint` writes to both control tables
        // and re-acquires the read lock through `_litestream_seq`, and the
        // invariant is that the tables exist before any control-table
        // statement — not only before a capture.
        self.ensure_control_tables()?;
        if self.is_unwritten()? {
            return Ok(());
        }

        // Read the WAL header before the checkpoint to detect a restart.
        let hdr = self.wal_header_bytes()?;

        // Copy the end of the WAL before the checkpoint to capture as much as
        // possible (db.go:1823-1826).
        self.verify_and_sync(None)?;

        let frame_size = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
        let pre_checkpoint_frame_n = if self.last_synced_wal_offset > WAL_HEADER_SIZE as i64 {
            (self.last_synced_wal_offset - WAL_HEADER_SIZE as i64) / frame_size
        } else {
            0
        };

        // A passive checkpoint does not acquire SQLite's writer lock. Hold a
        // short write transaction on the dedicated read-lock connection, then
        // sync again to seal every commit before running the checkpoint on the
        // main connection. Keep the barrier until the checkpoint completes.
        let pragma = if mode == CheckpointMode::Passive {
            self.exec_passive_checkpoint_with_barrier(passive_hook, passive_unlocked_hook)?
        } else {
            self.exec_checkpoint(mode)?
        };
        self.last_sync_timing.checkpoint_runs = 1;
        self.last_sync_timing.checkpoint_wal_frames = pragma.wal_frames.max(0) as u64;
        self.last_sync_timing.checkpoint_backfilled = pragma.backfilled.max(0) as u64;
        self.last_sync_timing.checkpoint_busy = u64::from(pragma.busy != 0);
        // The backfilled boundary in this WAL's coordinates. A short backfill
        // (a reader pinned the WAL) leaves the remainder counting toward the
        // next threshold, so a pinned WAL retries at the threshold and an
        // unpinned one does not retry at all.
        self.checkpointed_wal_offset =
            WAL_HEADER_SIZE as i64 + pragma.backfilled.max(0) * frame_size;
        // `wal_frames` is what the WAL had when SQLite moved it, with commits that came
        // after the last capture. TRUNCATE gives none.
        let captured = (self.last_synced_wal_offset - WAL_HEADER_SIZE as i64) / frame_size;
        if pragma.wal_frames > 0
            && pragma.backfilled == pragma.wal_frames
            && pragma.wal_frames <= captured
        {
            self.whole_wal = Some(WholeWal {
                txid: self.pos()?.txid,
                offset: self.last_synced_wal_offset,
            });
        }
        if let Some(hook) = post_barrier_hook {
            hook();
        }

        // Force a write so a restarted WAL has a new header and at least one
        // frame that verify can read.
        self.conn
            .execute_batch(
                "INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) \
                 ON CONFLICT (id) DO UPDATE SET seq = seq + 1",
            )
            .map_err(sql_err)?;

        // If the WAL header is unchanged, the WAL did not restart — done.
        let other = self.wal_header_bytes()?;
        if hdr == other {
            self.synced_since_checkpoint = false;
            return Ok(());
        }
        self.last_sync_timing.checkpoint_restarts = 1;

        // The WAL restarted. Grab the write lock, then either copy the new WAL
        // tail or take a complete boundary image. TRUNCATE always needs the
        // boundary image because SQLite reports zero frames after resetting the
        // WAL. A forced checkpoint also needs one if it covered more frames than
        // the sealed pre-checkpoint sync observed.
        self.conn
            .prepare_cached("BEGIN")
            .and_then(|mut statement| statement.execute([]))
            .map_err(sql_err)?;
        let post = (|| -> Result<()> {
            self.conn
                .prepare_cached("INSERT INTO _litestream_lock (id) VALUES (1)")
                .and_then(|mut statement| statement.execute([]))
                .map_err(sql_err)?;
            if mode == CheckpointMode::Truncate
                || (mode != CheckpointMode::Passive && pragma.wal_frames > pre_checkpoint_frame_n)
            {
                let info = SyncInfo {
                    offset: WAL_HEADER_SIZE as i64,
                    salt1: be_u32(&other[16..]),
                    salt2: be_u32(&other[20..]),
                    snapshotting: true,
                    reason: "checkpoint boundary snapshot".to_string(),
                    ..Default::default()
                };
                self.sync_inner(info)?;
            } else {
                self.verify_and_sync(None)?;
            }
            Ok(())
        })();
        // Always roll back the write transaction (db.go:1849,1867).
        let rb = rollback(&self.conn);
        post?;
        rb?;

        self.synced_since_checkpoint = false;
        Ok(())
    }

    /// Seals and runs a passive checkpoint while holding SQLite's writer lock.
    ///
    /// The writer barrier is on `conn`, and the read lock stays until the barrier is
    /// there and the WAL is sealed. Without it another connection can commit, move the
    /// whole WAL into the database and begin it anew. When the barrier then does not
    /// come, because the object has the lock for longer than the busy timeout, nothing
    /// tells of the pages that were in the old WAL. Litestream has this order too
    /// (`checkpointWithExecutor`, db.go). The checkpoint runs through `rtx_conn`, as
    /// SQLite does not permit it on the connection that owns the write transaction.
    fn exec_passive_checkpoint_with_barrier(
        &mut self,
        hook: Option<Box<dyn FnOnce() + Send>>,
        before_the_barrier: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<CheckpointPragma> {
        if let Some(hook) = before_the_barrier {
            hook();
        }

        let result = (|| -> Result<CheckpointPragma> {
            self.conn
                .prepare_cached("BEGIN")
                .and_then(|mut statement| statement.execute([]))
                .map_err(sql_err)?;
            self.conn
                .prepare_cached("INSERT INTO _litestream_lock (id) VALUES (1)")
                .and_then(|mut statement| statement.execute([]))
                .map_err(sql_err)?;

            // Commits can land between the earlier sync and the barrier. This second
            // sync seals them before the checkpoint. The first of them can have begun
            // the WAL anew, and `verify` knows whether the last capture had all of it.
            self.verify_and_sync(None)?;
            if let Some(hook) = hook {
                hook();
            }
            // Nobody commits until the barrier goes, and the read lock is back by then.
            self.whole_wal = None;
            self.release_read_lock()?;
            let pragma = Self::checkpoint_pragma_on(&self.rtx_conn, CheckpointMode::Passive);
            let reacquired = self.acquire_read_lock();
            let pragma = pragma?;
            reacquired?;
            Ok(pragma)
        })();

        // Preserve the operation error if both the operation and cleanup fail.
        let rollback_result = rollback(&self.conn);
        let pragma = result?;
        rollback_result?;
        Ok(pragma)
    }

    /// Releases the read lock, runs `PRAGMA wal_checkpoint(<mode>)`, and
    /// re-acquires the read lock — re-acquiring even on error.
    ///
    /// Ported from `DB.execCheckpoint` (db.go:1875-1919). The exact
    /// release→checkpoint→re-acquire sequence is load-bearing.
    fn exec_checkpoint(&mut self, mode: CheckpointMode) -> Result<CheckpointPragma> {
        // Ensure the read lock is removed before the checkpoint; defer the
        // re-acquire so it runs even on early return.
        self.whole_wal = None;
        self.release_read_lock()?;

        let result = if self.waits_for_readers {
            self.run_checkpoint_pragma(mode)
        } else {
            // The other statements of this connection wait for a writer, which is short.
            let at_once = self.conn.busy_timeout(Duration::ZERO).map_err(sql_err);
            let result = at_once.and_then(|()| self.run_checkpoint_pragma(mode));
            let waits = self.conn.busy_timeout(self.busy_timeout).map_err(sql_err);
            result.and_then(|pragma| waits.map(|()| pragma))
        };

        // Re-acquire the read lock immediately after the checkpoint (the deferred
        // re-acquire in Go). If the pragma succeeded, propagate any re-acquire
        // error; otherwise surface the original pragma error.
        let reacquire = self.acquire_read_lock();
        match (result, reacquire) {
            (Ok(pragma), Ok(())) => Ok(pragma),
            (Ok(_), Err(e)) => Err(e),
            (Err(e), _) => Err(e),
        }
    }

    /// Runs the raw `PRAGMA wal_checkpoint(<mode>)` and reads its 3-int result.
    fn run_checkpoint_pragma(&self, mode: CheckpointMode) -> Result<CheckpointPragma> {
        Self::checkpoint_pragma_on(&self.conn, mode)
    }

    fn checkpoint_pragma_on(conn: &Connection, mode: CheckpointMode) -> Result<CheckpointPragma> {
        let sql = format!("PRAGMA wal_checkpoint({mode})");
        conn.prepare_cached(&sql)
            .map_err(sql_err)?
            .query_row([], |row| {
                Ok(CheckpointPragma {
                    busy: row.get::<_, i64>(0)?,
                    wal_frames: row.get::<_, i64>(1)?,
                    backfilled: row.get::<_, i64>(2)?,
                })
            })
            .map_err(sql_err)
    }

    // ── CRC64 ──────────────────────────────────────────────────────────────

    /// Returns a CRC-64/ISO checksum of the database file and its current
    /// position, after forcing a RESTART checkpoint so the DB sits at the WAL
    /// start. Ported from `DB.CRC64` (db.go:2329-2359).
    pub fn crc64(&mut self) -> Result<(u64, Pos)> {
        // Force a RESTART checkpoint to ensure the DB is at the start of the WAL.
        self.checkpoint(CheckpointMode::Restart)?;

        let pos = self.pos()?;

        // Checksum the whole database (CRC64-ISO), page by page through the
        // VFS like every other database read.
        let pages = self.db_file_size()? / i64::from(self.page_size);
        let mut h = Crc64::new();
        for pgno in 1..=u32::try_from(pages).expect("page count") {
            h.update(&self.read_db_page(pgno)?);
        }
        Ok((h.sum64(), pos))
    }

    // ── Snapshot ───────────────────────────────────────────────────────────

    /// Writes a full database snapshot as an LTX file to `w` and returns the
    /// snapshot position. Ported from `DB.SnapshotReader` (db.go:1922-2021),
    /// which takes the memory of one page and of the page index.
    ///
    /// The snapshot spans `MinTXID=1 .. MaxTXID=pos.TXID` (db.go:1996-1997). Its
    /// page set is the full DB (lock page skipped), and — being a snapshot — the
    /// rolling post-apply checksum **is** tracked.
    pub fn snapshot_to_writer<W: std::io::Write>(&mut self, w: &mut W) -> Result<Pos> {
        if self.page_size == 0 {
            return Err(Error::Other(
                "db not ready: page size not initialized".into(),
            ));
        }

        let pos = self.pos()?;

        let db_size = self.db_file_size()?;
        let mut commit = (db_size / self.page_size as i64) as u32;

        let Scanned::Wal(scanned) = self.scan_wal(None, true)? else {
            return Err(wal_changed().into());
        };
        let wal = scanned.map_err(Error::from)?;
        let mut wal_file = self.host.open(&self.wal_path())?;
        if wal.commit > 0 {
            commit = wal.commit;
        }
        // Name the last committed frame, not the last frame read. A large
        // transaction spills pages to the WAL before it commits, and a
        // rollback leaves them there as valid frames after the last commit.
        let (wal_offset, sz) = if wal.end > 0 {
            let frame_size = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
            (wal.end - frame_size, frame_size)
        } else {
            (WAL_HEADER_SIZE as i64, 0)
        };
        let (salt1, salt2) = wal.salts;

        let header = ltx::Header {
            version: ltx::VERSION,
            flags: 0,
            page_size: self.page_size,
            commit,
            min_txid: TXID(1),
            max_txid: pos.txid,
            timestamp: self.host.now_unix_millis(),
            pre_apply_checksum: 0,
            wal_offset,
            wal_size: sz,
            wal_salt1: salt1,
            wal_salt2: salt2,
            node_id: 0,
        };

        // A snapshot tracks the rolling post-apply checksum (MinTXID==1, no
        // NoChecksum flag), the way decode_file verifies it. The trailer has
        // it, so one page at a time is enough.
        let pgnos = snapshot_page_numbers(self.page_size, commit);
        let rolling = self
            .encode_pages(w, header, &mut wal_file, &wal, &pgnos)?
            .ok_or_else(wal_changed)?;

        Ok(Pos::new(pos.txid, rolling))
    }

    /// Closes the database, releasing the read lock first so other processes can
    /// checkpoint. Ported from the read-lock-release + connection-close portion of
    /// `DB.Close` (db.go:623-647).
    pub fn close(mut self) -> Result<()> {
        self.release_read_lock()?;
        // The connection is dropped here, closing it.
        Ok(())
    }

    /// [`Self::close`], and [`Self::captured_to_the_end`] of the file that it leaves.
    /// `None` also when another connection committed while this one closed, or still
    /// has the database open.
    pub fn close_at_the_end(self) -> (Option<(TXID, u32)>, Result<()>) {
        self.close_at_the_end_with_hook(|| ())
    }

    fn close_at_the_end_with_hook(
        mut self,
        between: impl FnOnce(),
    ) -> (Option<(TXID, u32)>, Result<()>) {
        let end = self.end_of_capture().ok().flatten();
        between();
        // The last connection moves the WAL into the file and removes it, with what
        // came after the look above. An open file can be read after that, and nobody
        // writes to it any more, so this look decides.
        let (wal, page_size) = (self.wal_file.take(), self.page_size);
        let (host, path) = (self.host.clone(), self.wal_path());
        let closed = self.close();
        if let Some((TXID(0), info)) = &end {
            // A commit that came after the look is in the file that stayed open.
            let moved = host.metadata(&path).map_or(true, |wal| wal.len == 0);
            let whole =
                moved && wal.is_some_and(|mut wal| matches!(has_commit(&mut wal), Ok(false)));
            return (whole.then_some((TXID(0), info.prev_commit)), closed);
        }
        let end = end.zip(wal).and_then(|((txid, info), mut wal)| {
            let moved = host.metadata(&path).map_or(true, |wal| wal.len == 0);
            let whole = moved && matches!(commit_after(&mut wal, &info, page_size), Ok(false));
            whole.then_some((txid, info.prev_commit))
        });
        (end, closed)
    }
}

// ── free functions ─────────────────────────────────────────────────────────

/// A WAL starts over at most once under the read transaction of a capture, so the
/// second attempt has a WAL that stays.
const CAPTURE_ATTEMPTS: usize = 3;

fn wal_changed() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Interrupted,
        "the WAL changed while it was copied",
    )
}

/// Every page of a database of `commit` pages, without the lock page. Ported from
/// `DB.writeLTXFromDB` (db.go:1725-1770).
fn snapshot_page_numbers(page_size: u32, commit: u32) -> Vec<u32> {
    let lock = lock_pgno(page_size);
    (1..=commit).filter(|pgno| *pgno != lock).collect()
}

/// The pages of an incremental capture in ascending order: those in the WAL, and
/// those by which the database grew. The latter can be absent from the WAL range and
/// then come from the database file (Litestream #1292 / celld #150).
fn wal_page_numbers(page_size: u32, wal: &WalPages, prev_commit: u32, commit: u32) -> Vec<u32> {
    let lock = lock_pgno(page_size);
    let grown = (prev_commit.saturating_add(1)..=commit)
        .filter(|pgno| *pgno != lock && !wal.contains(*pgno));
    let mut pgnos: Vec<u32> = wal.numbers().chain(grown).collect();
    pgnos.sort_unstable();
    pgnos
}

/// Does this WAL, from its beginning, have a commit? One without a frame has none.
fn has_commit(file: &mut crate::HostFile) -> Result<bool> {
    if file.file_len()? < WAL_HEADER_SIZE as u64 {
        return Ok(false);
    }
    let wal = WalPages::scan(file, None, None, &|_| ())?.map_err(Error::from)?;
    Ok(wal.commit != 0)
}

/// Is there a commit in the WAL past the capture that ended at `info`? A WAL that
/// started over since then holds one, too.
fn commit_after(file: &mut crate::HostFile, info: &SyncInfo, page_size: u32) -> Result<bool> {
    let header = file.read_exact_at(0, WAL_HEADER_SIZE)?;
    if (be_u32(&header[16..]), be_u32(&header[20..])) != (info.salt1, info.salt2) {
        return Ok(true);
    }
    let first = WAL_HEADER_SIZE as i64;
    let frame = page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
    let resume = (info.offset != first).then_some((info.offset, info.salt1, info.salt2));
    let wal = WalPages::scan(file, resume, None, &|_| ())?.map_err(Error::from)?;
    if resume.is_none() && wal.file_len < (first + frame) as u64 {
        // No frame at all says nothing about a commit.
        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
    }
    Ok(wal.commit != 0)
}

/// Returns the size of the WAL for a given page size & count, in i64 math to
/// avoid u32 overflow with large page sizes. Ported from `calcWALSize`
/// (db.go:1193-1197).
fn calc_wal_size(page_size: u32, page_n: u32) -> i64 {
    WAL_HEADER_SIZE as i64 + (WAL_FRAME_HEADER_SIZE as i64 + page_size as i64) * page_n as i64
}

/// `true` if the error indicates an SQLITE_BUSY condition. Ported from
/// `isSQLiteBusyError` (db.go:1158-1167). Matches both the rusqlite busy code and
/// the Go substrings.
fn is_sqlite_busy_error(err: &Error) -> bool {
    // Prefer matching the rusqlite error code when present.
    if let Error::Other(b) = err {
        if let Some(re) = b.downcast_ref::<rusqlite::Error>() {
            if let Some(code) = re.sqlite_error_code() {
                if code == rusqlite::ErrorCode::DatabaseBusy
                    || code == rusqlite::ErrorCode::DatabaseLocked
                {
                    return true;
                }
            }
        }
    }
    let s = err.to_string();
    s.contains("database is locked") || s.contains("SQLITE_BUSY")
}

/// `true` if the error indicates disk space issues (ENOSPC/EDQUOT). Ported from
/// `isDiskFullError` (db.go:1169-1180) — case-insensitive substring
/// match for parity with the Go table. This classifier matches the background
/// monitor's disk-full temporary-file cleanup behavior (db.go:2304-2309).
#[cfg_attr(not(test), allow(dead_code))]
fn is_disk_full_error(err_msg: &str) -> bool {
    let s = err_msg.to_lowercase();
    s.contains("no space left on device")
        || s.contains("disk quota exceeded")
        || s.contains("enospc")
        || s.contains("edquot")
}

/// Rolls back the connection's current transaction, swallowing the
/// "already rolled back" / "no transaction is active" errors (issue #934).
/// Ported from `rollback` (litestream.go:130-135), adapted to rusqlite's message.
fn rollback(conn: &Connection) -> Result<()> {
    match conn
        .prepare_cached("ROLLBACK")
        .and_then(|mut statement| statement.execute([]).map(|_| ()))
    {
        Ok(()) => Ok(()),
        Err(e) => {
            let msg = e.to_string();
            // Go swallows "transaction has already been committed or rolled back".
            // rusqlite/SQLite reports "cannot rollback - no transaction is active".
            if msg.contains("transaction has already been committed or rolled back")
                || msg.contains("no transaction is active")
                || msg.contains("cannot rollback")
            {
                Ok(())
            } else {
                Err(sql_err(e))
            }
        }
    }
}

/// Reads the 32-byte WAL header. Ported from `readWALHeader`
/// (litestream.go:138-148): returns the header bytes; errors if the file is
/// missing or shorter than 32 bytes.
fn read_wal_header(host: &crate::LtxHost, path: &Path) -> Result<[u8; WAL_HEADER_SIZE]> {
    let mut file = host.open(path)?;
    let bytes = file.read_exact_at(0, WAL_HEADER_SIZE)?;
    Ok(bytes
        .try_into()
        .expect("the exact read has the header size"))
}

/// Writes `data` to `tmp_path`, fsyncs, then renames to `final_path` — the
/// crash-consistent atomic-write idiom. On any failure the temp
/// file is removed.
fn write_file_atomic(
    host: &crate::LtxHost,
    tmp_path: &str,
    final_path: &str,
    data: &[u8],
) -> Result<u64> {
    let result = (|| -> Result<u64> {
        let mut file = host.create(Path::new(tmp_path))?;
        file.write_all(data)?;
        let fsync = crate::host::telemetry_us();
        file.sync_all()?;
        let fsync_us = crate::host::telemetry_us().saturating_sub(fsync);
        drop(file);
        host.rename(Path::new(tmp_path), Path::new(final_path))?;
        Ok(fsync_us)
    })();
    if result.is_err() {
        let _ = host.remove_file(Path::new(tmp_path));
    }
    result
}

/// Recursively removes `.tmp` files under `root`. Ported from `removeTmpFiles`
/// (litestream.go:169-182): missing root / errored entries are skipped.
fn remove_tmp_files(host: &crate::LtxHost, root: &Path) -> Result<()> {
    fn walk(host: &crate::LtxHost, dir: &Path) {
        let entries = match host.read_dir(dir) {
            Ok(e) => e,
            Err(_) => return,
        };
        for ent in entries {
            let path = ent.path;
            if ent.is_dir {
                walk(host, &path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("tmp") {
                let _ = host.remove_file(&path);
            }
        }
    }
    walk(host, root);
    Ok(())
}

fn system_time_from_unix_millis(milliseconds: i64) -> SystemTime {
    if milliseconds >= 0 {
        UNIX_EPOCH + Duration::from_millis(milliseconds as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(milliseconds.unsigned_abs())
    }
}

/// Big-endian `u32` from the first four bytes of `b`.
#[inline]
fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

#[doc(hidden)]
#[cfg(test)]
#[path = "capture_tests.rs"]
mod capture_tests;

pub mod internal {
    /// [`super::Db::close_at_the_end`] with `between` where another connection can
    /// still commit.
    pub fn close_at_the_end_with_hook(
        db: super::Db,
        between: impl FnOnce(),
    ) -> Option<(crate::TXID, u32)> {
        db.close_at_the_end_with_hook(between).0
    }

    /// Returns active lookaside slots while SQLite compiles a statement on
    /// each connection owned by the managed database.
    pub fn lookaside_used_while_preparing(db: &super::Db) -> super::Result<(i32, i32)> {
        fn current(conn: &rusqlite::Connection) -> super::Result<i32> {
            let mut statement = std::ptr::null_mut();
            // SAFETY: the connection is live, SQLite owns the prepared
            // statement until the matching finalize, and the SQL includes its
            // trailing NUL.
            let result = unsafe {
                rusqlite::ffi::sqlite3_prepare_v2(
                    conn.handle(),
                    c"SELECT 1".as_ptr(),
                    -1,
                    &mut statement,
                    std::ptr::null_mut(),
                )
            };
            if result != rusqlite::ffi::SQLITE_OK {
                return Err(super::Error::Other(
                    "failed to prepare lookaside probe".into(),
                ));
            }

            let mut active = 0;
            let mut highwater = 0;
            // SAFETY: the connection and output pointers remain live for this
            // call. The status operation does not own either output value.
            let result = unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_LOOKASIDE_USED,
                    &mut active,
                    &mut highwater,
                    0,
                )
            };
            // SAFETY: prepare returned this statement exclusively to this
            // helper, including when the status operation fails.
            unsafe { rusqlite::ffi::sqlite3_finalize(statement) };
            if result != rusqlite::ffi::SQLITE_OK {
                return Err(super::Error::Other(
                    "failed to read SQLite lookaside status".into(),
                ));
            }
            Ok(active)
        }

        Ok((current(&db.conn)?, current(&db.rtx_conn)?))
    }

    /// Counts SQL compilations on the capture's connections: SQLite runs the
    /// authorizer once per compilation, so the counter moves for a fresh
    /// `prepare` and for a re-prepare, and stays still for a cached statement.
    /// (Installing the authorizer expires the statements compiled so far, so
    /// the first sync after this call compiles once more.)
    pub fn count_sql_compilations(
        db: &mut super::Db,
    ) -> Result<std::sync::Arc<std::sync::atomic::AtomicU64>> {
        use rusqlite::hooks::{AuthContext, Authorization};
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        for conn in [&mut db.conn, &mut db.rtx_conn] {
            let counter = counter.clone();
            conn.authorizer(Some(move |_: AuthContext<'_>| {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Authorization::Allow
            }))
            .map_err(sql_err)?;
        }
        Ok(counter)
    }

    use super::*;

    pub struct VerifyInfo {
        inner: SyncInfo,
        pub offset: i64,
        pub prev_commit: u32,
        pub snapshotting: bool,
        pub reason: String,
    }

    pub fn calc_wal_size(page_size: u32, page_n: u32) -> i64 {
        super::calc_wal_size(page_size, page_n)
    }

    pub fn is_sqlite_busy_error(error: &Error) -> bool {
        super::is_sqlite_busy_error(error)
    }

    pub fn is_disk_full_error(message: &str) -> bool {
        super::is_disk_full_error(message)
    }

    pub fn read_lock_held(db: &Db) -> bool {
        db.read_lock_held
    }

    /// Run one `sync` with `hook` invoked between `verify` and the capture
    /// read — the only window in which a WAL change can reach the
    /// previous-frame check without `verify` seeing it first.
    pub fn sync_with_verify_hook(db: &mut Db, hook: impl FnOnce() + 'static) -> Result<()> {
        db.sync_with_verify_hook(Some(Box::new(hook)))
    }

    pub fn wal_journal_mode(db: &Db) -> Result<String> {
        db.conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn wal_autocheckpoint(db: &Db) -> Result<i64> {
        db.conn
            .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))
            .map_err(sql_err)
    }

    /// The effective `PRAGMA cache_size` of the writer connection.
    pub fn writer_cache_size(db: &Db) -> Result<i64> {
        db.conn
            .query_row("PRAGMA cache_size", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn read_lock_connection_cache_size(db: &Db) -> Result<i64> {
        db.rtx_conn
            .query_row("PRAGMA cache_size", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn rollback_read_lock_connection(db: &Db) -> Result<()> {
        db.rtx_conn.execute_batch("ROLLBACK").map_err(sql_err)
    }

    pub fn release_read_lock(db: &mut Db) -> Result<()> {
        db.release_read_lock()
    }

    pub fn acquire_read_lock(db: &mut Db) -> Result<()> {
        db.acquire_read_lock()
    }

    pub fn verify(db: &mut Db) -> Result<VerifyInfo> {
        let inner = db.verify()?;
        Ok(VerifyInfo {
            offset: inner.offset,
            prev_commit: inner.prev_commit,
            snapshotting: inner.snapshotting,
            reason: inner.reason.clone(),
            inner,
        })
    }

    pub fn sync_inner(db: &mut Db, info: VerifyInfo) -> Result<bool> {
        db.sync_inner(info.inner)
    }

    pub fn read_wal_header(db: &Db) -> Result<[u8; WAL_HEADER_SIZE]> {
        super::read_wal_header(&db.host, &db.wal_path())
    }

    pub fn invalidate_pos_cache(db: &mut Db) {
        db.invalidate_pos_cache();
    }

    pub fn ltx_level_dir(db: &Db, level: u32) -> String {
        db.ltx_level_dir(level)
    }

    pub fn checkpoint_passive_with_barrier_hook(
        db: &mut Db,
        hook: Box<dyn FnOnce() + Send>,
    ) -> Result<()> {
        db.checkpoint_with_passive_hooks(CheckpointMode::Passive, Some(hook), None, None)
    }

    pub fn checkpoint_passive_with_unlocked_hook(
        db: &mut Db,
        hook: Box<dyn FnOnce() + Send>,
    ) -> Result<()> {
        db.checkpoint_with_passive_hooks(CheckpointMode::Passive, None, Some(hook), None)
    }

    /// Run a passive checkpoint with `hook` invoked after the writer barrier
    /// dropped and before the sealing write: the window in which another
    /// writer can take the lock and restart the WAL itself.
    pub fn checkpoint_passive_with_post_barrier_hook(
        db: &mut Db,
        hook: Box<dyn FnOnce() + Send>,
    ) -> Result<()> {
        db.checkpoint_with_passive_hooks(CheckpointMode::Passive, None, None, Some(hook))
    }

    pub fn be_u32(bytes: &[u8]) -> u32 {
        super::be_u32(bytes)
    }
}
