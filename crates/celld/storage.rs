// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// This is V8-thread SQLite plumbing outside the Actor execution domain.
#![allow(clippy::disallowed_methods)]

//! Cell storage: SQLite backing for the Durable Object storage API.
//!
//! DO's `ctx.storage` is async in JS but synchronous underneath (local SQLite).
//! We expose synchronous Rust ops to V8 and wrap them in `async` in the JS
//! harness — same contract, no thread-hopping. Each cell is its OWN db file
//! (its own replicated, epoch-fenced bucket prefix), so the JS thread holds a
//! `scope -> Connection` map: `open` on activate, `close` on evict. The
//! `scope` column survives from the single-db era and still keys rows, but a
//! db now holds exactly one cell.
use anyhow::Context as _;
use base64::Engine as _;
use rusqlite::{Connection, OptionalExtension};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::commit_signal::{self, CommitSignal};
use crate::statement_limit;

pub(crate) mod wake_record;

/// Read the alarm and its identity before releasing the source's SQLite lock.
pub(crate) fn alarm_snapshot(scope: &str) -> anyhow::Result<celld_logic::wake::AlarmSnapshot> {
    let epoch = dbs(|dbs| {
        let dbs = dbs.borrow();
        let cell = dbs.get(scope).filter(|cell| cell.replicated_wake);
        cell.map(|cell| cell.epoch)
    });
    let Some(epoch) = epoch else {
        return Ok(celld_logic::wake::AlarmSnapshot::without_wake(
            alarm_state(scope).map(|(at_ms, _)| at_ms),
        ));
    };
    with(scope, |c| {
        wake_record::snapshot(
            c,
            scope,
            epoch,
            total_changes(c) + data_version(c) + schema_version(c),
        )
    })
    .context("wake snapshot has no open cell")?
}

/// The storage of every cell one isolate hosts.
///
/// This state was thread-local, which was correct while a cell isolate *was*
/// a thread. It is not correct once a cell event is driven by a tokio task:
/// its turns run on whatever worker holds the isolate, so state keyed by
/// thread would be invisible to the next turn. The state therefore belongs
/// to the isolate, which is the thing a cell truly lives in.
///
/// Nothing here is synchronised, and it does not need to be: a turn holds
/// the isolate lock, so exactly one thread can reach these maps at a time.
/// That is the same guarantee the thread gave, obtained from the isolate
/// instead.
#[derive(Default)]
pub struct Cells {
    dbs: RefCell<HashMap<String, OpenCell>>,
    active_alarms: RefCell<HashMap<String, ActiveAlarm>>,
    /// Committed alarm mutations no turn has taken yet, `-1` for a delete.
    /// The turn that committed one drains it (`take_alarm_moves`) and the
    /// drive reports it to the host: the alarm move is a turn *output*,
    /// like the ops a turn starts, not a side channel to poll.
    alarm_moves: RefCell<HashMap<String, celld_logic::wake::AlarmSnapshot>>,
    alarm_dirty: RefCell<HashSet<String>>,
    sync_list_cursors: RefCell<HashMap<u64, SyncListCursor>>,
    sql_cursors: RefCell<HashMap<u64, SqlCursor>>,
    sql_statement_caches: RefCell<HashMap<String, SqlStatementCache>>,
    sql_critical_errors: RefCell<HashMap<String, String>>,
    /// The root cell of each open facet. The connections are borrowed while a
    /// write fails, so the failure cannot ask them.
    facet_roots: RefCell<HashMap<String, String>>,
    /// The schema cookie last read for a cell, and what it was read against.
    schema_cookies: RefCell<HashMap<String, SchemaCookie>>,
}

/// The database and the ownership epoch that authorized its activation.
///
/// These values are one residency invariant. Keeping them in one map entry
/// prevents asynchronous object-store work from recovering an epoch through a
/// later ownership lookup after a takeover.
struct OpenCell {
    connection: Connection,
    epoch: u64,
    replicated_wake: bool,
    backing: StorageBacking,
    /// The committed-write position the first event of this activation
    /// started at. celld's own activation writes sit at or below it, so a
    /// read-only answer reports what it observed only above it, and a reader
    /// on a cell no handler has written asks for no proof.
    published_position: Option<u64>,
    /// The committed-write position before the last explicit transaction began.
    /// While one is open it is still the position: SQLite counts the rows of a
    /// transaction at once, and no proof can cover them before the commit.
    before_transaction: u64,
    /// The replicator learns of commits here. It is below the connection, so that
    /// it goes after it.
    commits: Option<Arc<CommitSignal>>,
    watched: bool,
    /// When the database was last used, on the monotonic clock.
    used_ms: std::cell::Cell<u64>,
    /// The event that opened the last transaction of the application, by the id of
    /// its `IoContext`. See [`roll_back_cut_transactions`].
    transaction_event: Option<u64>,
}

impl OpenCell {
    fn used(&self) {
        self.used_ms.set(crate::asyncrt::mono_ms());
    }
}

enum StorageBacking {
    File {
        path: String,
        vfs: Option<String>,
        root_scope: String,
        facet_path: Vec<String>,
    },
    /// A facet: a database and a replication stream of its own
    /// (`crate::facet_streams`), opened inside its root's activation.
    Embedded {
        stream: String,
        root_path: String,
        root_vfs: Option<String>,
        root_scope: String,
        facet_path: Vec<String>,
        /// Unique to this opening of the facet within the process. A facet
        /// that its root reopens, even at the same scope and epoch after a
        /// generation swap, is a new actor and takes a new value.
        opening: u64,
        /// The root cell's gate sample, see [`StorageIdentity::root_position`].
        root_position: u64,
        root_observed: Option<u64>,
    },
}

#[derive(Clone)]
pub(crate) struct StorageIdentity {
    pub root_path: String,
    /// The VFS of a root that was paged in. Its file has holes until the
    /// background fill has completed, so each connection to it needs this one.
    pub root_vfs: Option<String>,
    pub root_scope: String,
    pub facet_path: Vec<String>,
    pub epoch: u64,
    /// A committed-write position of `root_scope`, sampled in the isolate that
    /// holds the root database.
    ///
    /// A facet is not a cell: it has no ownership of its own, so an egress it
    /// raises passes the root cell's output gate, which also holds whatever
    /// the root revealed to the facet in the call. The facet's isolate holds
    /// no connection to the root database and therefore cannot name a
    /// position in the root cell's space, so the sample travels with the
    /// facet. The facet's own writes are proved on the facet's own stream.
    pub root_position: u64,
    /// What a read-only answer of `root_scope` reports as observed at the same
    /// moment. A facet's read-only egress carries it, so a commit the facet
    /// can reveal is held exactly as the root cell's own reader holds it.
    pub root_observed: Option<u64>,
}

/// The cell an embedded facet's outbound effects gate against, and the sample
/// that names what they can reveal. See [`StorageIdentity::root_position`].
#[derive(Clone)]
pub(crate) struct RootGate {
    pub cell: String,
    /// The facet's own replication stream, which proves its writes.
    pub stream: String,
    /// The epoch the root cell was resident at when the sample was taken. The
    /// core refuses a ticket that names another epoch, so a facet image that
    /// outlived a reset cannot acknowledge a discarded write.
    pub epoch: u64,
    pub position: u64,
    pub observed: Option<u64>,
}

/// A cached `PRAGMA schema_version`, and the two things that can invalidate
/// it.
///
/// The pragma is a real query: it takes a shared pager lock, which is an
/// `fcntl` on the database file. `write_position` samples it twice per cell
/// event — once before the handler and once to take the write delta — so a
/// handler that touches no storage at all still paid two locked reads. A
/// profile of `/c/hello` found them; they were the single largest term the
/// stateless path does not have.
///
/// The cookie cannot move unless a statement runs on the connection, so a
/// sample that sees neither a new prepare nor a new completed change can
/// reuse the last value. Both counters are cheap: one atomic load and one
/// `sqlite3_total_changes64` call, neither of which touches the file.
struct SchemaCookie {
    cookie: u64,
    changes: u64,
    prepares: u64,
}

/// Statements prepared across every cell in the process.
///
/// Bumped by the SQL authorizer, which SQLite calls while preparing each
/// statement, so it counts exactly the events that can move a schema
/// cookie. Process-wide rather than per cell because the authorizer is a
/// bare function with no scope in hand — which only costs a cell an extra
/// pragma when *another* cell ran SQL, and never returns a stale answer.
static SQL_PREPARES: AtomicU64 = AtomicU64::new(0);

/// The KV statements. One text per operation, shared by every call site, so
/// the connection's statement cache holds one compiled statement for each
/// and a request pays no SQL parse for its gets and puts: at 7,000 writes/s
/// the fleet profile put ~7% of a node's CPU in `sqlite3Prepare` for these
/// three texts alone.
const KV_GET_SQL: &str = "SELECT v FROM _cf_KV WHERE scope=?1 AND k=?2";
pub(crate) const KV_PUT_SQL: &str = "INSERT INTO _cf_KV(scope,k,v) VALUES(?1,?2,?3) \
     ON CONFLICT(scope,k) DO UPDATE SET v=excluded.v";
pub(crate) const KV_DELETE_SQL: &str = "DELETE FROM _cf_KV WHERE scope=?1 AND k=?2";

/// The number of SQL compilations so far, for a test assertion: a
/// warm cell's gets and puts must not move it.
#[cfg(celld_internal_tests)]
pub fn sql_prepares_for_test() -> u64 {
    SQL_PREPARES.load(Ordering::Relaxed)
}

/// SAFETY: the cursors and statement caches hold raw SQLite handles, so this
/// is not `Send` by inference. It is `Send` in fact: the handles move
/// between threads only with the isolate that owns them, and a thread
/// reaches them only while it holds that isolate's lock.
unsafe impl Send for Cells {}

thread_local! {
    /// The cells of the isolate this thread currently holds, or null.
    ///
    /// A pointer rather than the state itself: the state belongs to the
    /// isolate and only its address is thread business. `install` sets it
    /// for one turn, so the pointer is live exactly when a turn is running.
    static CURRENT_CELLS: std::cell::Cell<*const Cells> =
        const { std::cell::Cell::new(std::ptr::null()) };
    #[cfg(celld_internal_tests)]
    static THREAD_OWNS_CELLS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Cells {
    /// Make these cells reachable by the storage API for one turn.
    ///
    /// Restores whatever was installed before, so a nested entry — which the
    /// blocking cell run loop still does — leaves the outer turn's cells in
    /// place on the way out.
    pub fn install(&self) -> Installed {
        #[cfg(celld_internal_tests)]
        if THREAD_OWNS_CELLS.get() {
            return Installed(CURRENT_CELLS.get());
        }
        Installed(CURRENT_CELLS.replace(self))
    }
}

pub struct Installed(*const Cells);

impl Drop for Installed {
    fn drop(&mut self) {
        CURRENT_CELLS.set(self.0);
    }
}

#[cfg(celld_internal_tests)]
pub fn install_for_test() {
    thread_local! {
        static OWN: Cells = Cells::default();
    }
    OWN.with(|cells| CURRENT_CELLS.set(cells));
    THREAD_OWNS_CELLS.set(true);
}

/// Reach the current isolate's cells.
fn cells<T>(f: impl FnOnce(&Cells) -> T) -> T {
    let cells = CURRENT_CELLS.get();
    assert!(!cells.is_null(), "cell storage reached outside a turn");
    // SAFETY: non-null only between `Cells::install` and dropping its guard,
    // which spans one turn and therefore holds the isolate lock. The isolate
    // owns the state and outlives the turn.
    f(unsafe { &*cells })
}

// One accessor per map, so a call site names the state it wants and nothing
// else. Each takes the closure the thread-local `with` took, unchanged.
fn dbs<T>(f: impl FnOnce(&RefCell<HashMap<String, OpenCell>>) -> T) -> T {
    cells(|c| f(&c.dbs))
}

fn active_alarms<T>(f: impl FnOnce(&RefCell<HashMap<String, ActiveAlarm>>) -> T) -> T {
    cells(|c| f(&c.active_alarms))
}

fn alarm_moves<T>(
    f: impl FnOnce(&RefCell<HashMap<String, celld_logic::wake::AlarmSnapshot>>) -> T,
) -> T {
    cells(|c| f(&c.alarm_moves))
}

fn alarm_dirty<T>(f: impl FnOnce(&RefCell<HashSet<String>>) -> T) -> T {
    cells(|c| f(&c.alarm_dirty))
}

fn sync_list_cursors<T>(f: impl FnOnce(&RefCell<HashMap<u64, SyncListCursor>>) -> T) -> T {
    cells(|c| f(&c.sync_list_cursors))
}

fn sql_cursors<T>(f: impl FnOnce(&RefCell<HashMap<u64, SqlCursor>>) -> T) -> T {
    cells(|c| f(&c.sql_cursors))
}

fn sql_statement_caches<T>(f: impl FnOnce(&RefCell<HashMap<String, SqlStatementCache>>) -> T) -> T {
    cells(|c| f(&c.sql_statement_caches))
}

fn sql_critical_errors<T>(f: impl FnOnce(&RefCell<HashMap<String, String>>) -> T) -> T {
    cells(|c| f(&c.sql_critical_errors))
}

/// Fail every later call on `scope` with `error`, until its database is opened
/// again. The first time, tell the core, which starts the cell again. A facet
/// lives in the runtime of its root cell.
fn latch_critical_error(scope: &str, error: &str) {
    let first = sql_critical_errors(|errors| {
        let mut errors = errors.borrow_mut();
        let first = !errors.contains_key(scope);
        errors
            .entry(scope.to_string())
            .or_insert_with(|| error.to_string());
        first
    });
    if first {
        let (error, _) = crate::engine_api::take_mark(error);
        tracing::warn!(scope, error, "the database of a cell failed");
        let root = cells(|c| c.facet_roots.borrow().get(scope).cloned());
        crate::host_channels::report_broken_cell(root.unwrap_or_else(|| scope.to_string()));
    }
}

/// The heap memory one cell can hold in cached SQL statements. The budget
/// counts the bytes SQLite reports for each compiled program, and
/// `finish_open()` disables lookaside on every connection, so a reported byte
/// is a real heap byte and the budget bounds the cache.
const SQL_STATEMENT_CACHE_MAX_SIZE: usize = 128 * 1024;

#[derive(Clone, Copy)]
struct ActiveAlarm {
    fired_at_ms: i64,
    generation: Option<i64>,
}

// Keep a keyset position, not a stepped SQLite statement. LTX checkpoints
// write their control tables through another connection; a retained read
// snapshot then makes application writes fail with SQLITE_BUSY_SNAPSHOT.
// Fetching one row per step also keeps abandoned iterators harmless without
// materializing an unbounded list or depending on JavaScript iterator cleanup.
struct SyncListCursor {
    scope: String,
    lower: Bound<String>,
    end: Option<String>,
    remaining: usize,
    reverse: bool,
}

struct SqlCursor {
    scope: String,
    database: *mut rusqlite::ffi::sqlite3,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    changes_before: u64,
    cache_query: Option<Arc<str>>,
}

#[derive(Default)]
struct SqlStatementCache {
    entries: HashMap<Arc<str>, CachedSqlStatement>,
    total_size: usize,
    clock: u64,
}

struct CachedSqlStatement {
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    use_count: u64,
    size: usize,
    last_used: u64,
}

impl Drop for CachedSqlStatement {
    fn drop(&mut self) {
        if !self.statement.is_null() {
            // SAFETY: an idle cache slot exclusively owns its statement.
            unsafe {
                rusqlite::ffi::sqlite3_finalize(self.statement);
            }
        }
    }
}

impl Drop for SqlCursor {
    fn drop(&mut self) {
        if self.statement.is_null() {
            return;
        }
        let statement = std::mem::replace(&mut self.statement, std::ptr::null_mut());
        if let Some(query) = self.cache_query.take() {
            recycle_sql_statement(&self.scope, &query, statement);
        } else {
            // SAFETY: this cursor exclusively owns its one-off statement.
            unsafe {
                rusqlite::ffi::sqlite3_finalize(statement);
            }
        }
    }
}

/// A WAL grows while a cursor of the application is open, and SQLite does not make its
/// file smaller by itself. The checkpoints of the replicator keep an ordinary WAL below
/// this, so that it is not cut and grown again each time.
const WAL_KEEPS_BYTES: u64 = 4 << 20;

#[doc(hidden)]
pub fn schema(c: &Connection) -> anyhow::Result<()> {
    // OFF while schema() runs, then NORMAL for the steady state. schema()
    // writes only pragmas and celld's own tables, never user data, so a
    // crash mid-schema loses nothing a re-open does not rebuild. The point
    // is the fsync the next line would otherwise force: switching a fresh
    // database to WAL is durable, so SQLite fsyncs the header under every
    // synchronous level except OFF — and that lone fsync, serialized by the
    // filesystem journal, capped cold-cell creation near 1,000/s at idle
    // CPU while warm cells ran at 22k (engine/pathological-load.md).
    c.pragma_update(None, "synchronous", "OFF")?;
    c.pragma_update(None, "journal_mode", "WAL")?;
    // SQLite cuts the file to this size when the next write begins the WAL anew.
    c.query_row(
        &format!("PRAGMA journal_size_limit={WAL_KEEPS_BYTES}"),
        [],
        |_| Ok(()),
    )?;
    // celld shipped these as `kv`, `alarms` and `cell_metadata` until
    // 2026-08-06 -- names a userland table can collide with, and which a
    // library that drops everything except `_cf_*` will happily delete
    // (denoland/celld#122). Cloudflare's own names are `_cf_KV`, `_cf_ALARM`
    // and `_cf_METADATA`; adopt them and carry existing cells across. The
    // rename is a metadata-only operation, and it runs before the CREATE
    // statements so an already-migrated cell falls straight through.
    for (legacy, current) in [
        ("kv", "_cf_KV"),
        ("alarms", "_cf_ALARM"),
        ("cell_metadata", "_cf_METADATA"),
    ] {
        let exists = |name: &str| -> rusqlite::Result<bool> {
            c.query_row(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1",
                [name],
                |_| Ok(()),
            )
            .optional()
            .map(|found| found.is_some())
        };
        if exists(legacy)? && !exists(current)? {
            c.execute_batch(&format!("ALTER TABLE {legacy} RENAME TO {current}"))?;
        }
    }
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_KV \
         (scope TEXT, k TEXT, v TEXT, PRIMARY KEY(scope,k))",
        [],
    )?;
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_ALARM \
         (scope TEXT PRIMARY KEY, at_ms INTEGER, retry INTEGER DEFAULT 0, \
          counted_retry INTEGER NOT NULL DEFAULT 0, \
          generation INTEGER NOT NULL DEFAULT 0)",
        [],
    )?;
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_METADATA \
         (scope TEXT PRIMARY KEY, actor_name TEXT)",
        [],
    )?;
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_FACETS \
         (scope TEXT NOT NULL, path TEXT NOT NULL, image BLOB NOT NULL, \
          PRIMARY KEY(scope,path)) WITHOUT ROWID",
        [],
    )?;
    let alarm_columns = {
        let mut statement = c.prepare("PRAGMA table_info(_cf_ALARM)")?;
        let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
        columns.collect::<rusqlite::Result<Vec<_>>>()?
    };
    if !alarm_columns.iter().any(|column| column == "generation") {
        c.execute(
            "ALTER TABLE _cf_ALARM ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !alarm_columns.iter().any(|column| column == "counted_retry") {
        c.execute(
            "ALTER TABLE _cf_ALARM ADD COLUMN counted_retry INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    // NORMAL, not the FULL default: with WAL, commits then skip the
    // per-commit WAL fsync (measured 1.4ms -> 19us per put on cloud
    // disks; the fsync was the entire single-cell write budget).
    // Process crashes lose nothing. An OS/power crash may lose the
    // last commits locally — celld's durability boundary for node
    // loss is LTX replication either way, and replicated-WAL setups
    // conventionally run NORMAL.
    c.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(())
}

thread_local! {
    /// True only while a statement the application authored is running.
    /// The `_cf_` reservation exists to keep application SQL out of celld's
    /// own tables, and celld's tables now carry that prefix
    /// (denoland/celld#122), so the engine's own statements must not be
    /// judged by it. Everything else the authorizer denies -- pragmas,
    /// ATTACH, load_extension -- stays denied for both.
    static USER_SQL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `callback` with application-SQL restrictions in force.
pub(crate) fn as_user_sql<T>(callback: impl FnOnce() -> T) -> T {
    USER_SQL.with(|flag| flag.set(true));
    let result = callback();
    USER_SQL.with(|flag| flag.set(false));
    result
}

fn is_reserved_sql_name(name: &str) -> bool {
    USER_SQL.with(std::cell::Cell::get)
        && (name
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("_cf_"))
            // The ltx replicator's control tables predate the `_cf_` prefix
            // convention; application SQL that touches them breaks WAL
            // capture for the cell, so they are reserved the same way.
            || celld_ltx::db::is_control_table(name))
}

fn valid_sql_boolean(value: &str) -> bool {
    let value = value.trim();
    let value = value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .or_else(|| {
            value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
        })
        .unwrap_or(value);
    matches!(
        value.to_ascii_lowercase().as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "1" | "0"
    )
}

#[cfg(all(test, celld_internal_tests))]
mod internal_tests {
    include!(env!("CELLD_INTERNAL_STORAGE_TESTS"));
}

fn valid_sql_i32(value: &str) -> bool {
    value.parse::<i32>().is_ok()
        || value
            .strip_prefix("0x")
            .or_else(|| value.strip_prefix("0X"))
            .and_then(|digits| u32::from_str_radix(digits, 16).ok())
            .is_some_and(|number| number <= i32::MAX as u32)
}

/// The pragmas that application SQL can set. SQLite keeps each of them on the connection
/// until it is set again, so D1 puts them back: see [`d1_run`].
const SQL_SETTINGS: [&str; 7] = [
    "case_sensitive_like",
    "foreign_keys",
    "defer_foreign_keys",
    "ignore_check_constraints",
    "legacy_alter_table",
    "recursive_triggers",
    "reverse_unordered_selects",
];

fn allowed_sql_pragma(name: &str, value: Option<&str>) -> bool {
    let name = name.to_ascii_lowercase();
    if SQL_SETTINGS.contains(&name.as_str()) {
        return value.is_none_or(valid_sql_boolean);
    }
    match name.as_str() {
        // `schema_version` (read-only) is a deliberate one-pragma divergence
        // from workerd's list: `write_position` reads the schema cookie on
        // this connection under the normal authorizer, because toggling the
        // authorizer off and on around the read expires prepared statements
        // and must not run concurrently with an active one — and
        // `write_position` is called from egress paths that can overlap a
        // cursor.
        "data_version" | "schema_version" => value.is_none(),
        // The table-valued form accepts a name; both forms only inspect the schema.
        "table_list" => true,
        "table_info" | "table_xinfo" | "foreign_key_list" | "index_info" | "index_list"
        | "index_xinfo" => value.is_some_and(|name| !is_reserved_sql_name(name)),
        "foreign_key_check" => value.is_none_or(|name| !is_reserved_sql_name(name)),
        "quick_check" => {
            value.is_none_or(|value| value.parse::<u32>().is_ok() || !is_reserved_sql_name(value))
        }
        "optimize" => value.is_none_or(valid_sql_i32),
        _ => false,
    }
}

/// Whether the device failed a call on a cell's own files (`EIO`).
///
/// Discarding the database is right only then. A full disk, a timeout or a
/// refusing store can pass on the next attempt. Of the SQLite codes only
/// `SQLITE_IOERR_CORRUPTFS` counts, which the unix VFS returns for a read that
/// the device failed: the paged VFS answers a failed bucket read with
/// `SQLITE_IOERR_READ`, and SQLite files a full disk under other `IOERR` codes.
pub(crate) fn is_device_failure(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| match cause.downcast_ref() {
        Some(celld_ltx::Error::Io(error)) => error.raw_os_error() == Some(libc::EIO),
        Some(celld_ltx::Error::Other(error)) => matches!(
            error.downcast_ref(),
            Some(rusqlite::Error::SqliteFailure(failure, _))
                if failure.extended_code == rusqlite::ffi::SQLITE_IOERR_CORRUPTFS
        ),
        _ => false,
    })
}

#[cfg(test)]
#[path = "nested_sql_tests.rs"]
mod nested_sql_tests;

#[cfg(test)]
mod device_failure_tests {
    use super::is_device_failure;

    #[test]
    fn only_a_device_error_on_the_database_counts() {
        let barrier = |error: celld_ltx::Error| {
            anyhow::Error::new(error)
                .context("ltx wal capture")
                .context("final durability failed")
        };
        let os = |code| celld_ltx::Error::Io(std::io::Error::from_raw_os_error(code));
        let sqlite = |code| {
            celld_ltx::Error::Other(Box::new(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(code),
                None,
            )))
        };
        assert!(is_device_failure(&barrier(os(libc::EIO))));
        assert!(is_device_failure(&barrier(sqlite(
            rusqlite::ffi::SQLITE_IOERR_CORRUPTFS
        ))));
        // The capture names the file that it could not read back.
        let file = |error| {
            let error = celld_ltx::new_ltx_error("open", "db/0/1-1.ltx", 0, 1, 1, error);
            celld_ltx::Error::Ltx(Box::new(error))
        };
        let unreadable = file(os(libc::EIO));
        let text = format!("open ltx file db/0/1-1.ltx: {}", os(libc::EIO));
        assert_eq!(unreadable.to_string(), text);
        assert!(is_device_failure(&barrier(unreadable)));
        for passing in [
            os(libc::ENOSPC),
            os(libc::ENOENT),
            os(libc::EMFILE),
            sqlite(rusqlite::ffi::SQLITE_FULL),
            sqlite(rusqlite::ffi::SQLITE_BUSY),
            // A full disk can fail the shared memory of the WAL.
            sqlite(rusqlite::ffi::SQLITE_IOERR_SHMSIZE),
            // A paged database that the bucket does not serve.
            sqlite(rusqlite::ffi::SQLITE_IOERR_READ),
            file(os(libc::EMFILE)),
            file(celld_ltx::Error::LTXCorrupted),
        ] {
            let passing = barrier(passing);
            assert!(!is_device_failure(&passing), "{passing:#}");
        }
        let elsewhere = anyhow::Error::new(std::io::Error::from_raw_os_error(libc::EIO));
        assert!(!is_device_failure(&elsewhere));
        assert!(!is_device_failure(&anyhow::anyhow!("timed out after 10s")));
    }
}

#[cfg(test)]
mod page_cache_tests {
    use super::*;

    /// The bytes in the page cache of one database.
    fn cached(scope: &str) -> u64 {
        let used_ms = dbs(|databases| databases.borrow()[scope].used_ms.replace(u64::MAX));
        let caches = page_caches();
        dbs(|databases| databases.borrow()[scope].used_ms.set(used_ms));
        let cache = caches.iter().find(|(used_ms, _)| *used_ms == u64::MAX);
        cache.unwrap().1
    }

    fn sum(scope: &str) -> i64 {
        let sum = "SELECT coalesce(sum(length(value)), 0) FROM t";
        with(scope, |c| c.query_row(sum, [], |row| row.get(0)).unwrap()).unwrap()
    }

    const FILL: &str = "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c \
                        WHERE n < 3000) INSERT INTO t SELECT randomblob(1000) FROM c";

    #[test]
    fn an_idle_database_gives_its_pages_back_and_loses_nothing() {
        crate::asyncrt::unit_test_runtime();
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir().unwrap();
        for scope in ["idle", "used", "writing"] {
            let path = directory.path().join(scope);
            open(scope, path.to_str().unwrap()).unwrap();
            sql_exec(scope, "CREATE TABLE t (value BLOB)", &[]).unwrap();
            sql_exec(scope, FILL, &[]).unwrap();
            assert_eq!(sum(scope), 3_000_000);
            assert!(cached(scope) > 1_000_000, "{}", cached(scope));
        }
        // Three megabytes of a transaction, more than the cache can hold.
        transaction_control("writing", "start", false, "").unwrap();
        sql_exec("writing", FILL, &[]).unwrap();
        let before = page_cache_bytes();

        std::thread::sleep(std::time::Duration::from_millis(5));
        let now_ms = crate::asyncrt::mono_ms();
        assert_eq!(sum("used"), 3_000_000);
        release_idle_page_caches(now_ms);

        assert!(cached("idle") < 100_000, "{}", cached("idle"));
        assert!(cached("used") > 1_000_000, "{}", cached("used"));
        assert!(page_cache_bytes() + 1_000_000 < before);
        assert_eq!(sum("idle"), 3_000_000);
        // The open transaction keeps what it has not written yet, and commits.
        assert_eq!(sum("writing"), 6_000_000);
        transaction_control("writing", "commit", false, "").unwrap();
        assert_eq!(sum("writing"), 6_000_000);
        for scope in ["idle", "used", "writing"] {
            close(scope);
        }
    }
}

#[cfg(test)]
mod pragma_tests {
    use super::*;

    #[test]
    fn bound_table_list_query_reads_an_application_table() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection
            .execute("CREATE TABLE histories (id INTEGER)", [])
            .unwrap();
        connection.authorizer(Some(authorize_sql)).unwrap();

        let rows = as_user_sql(|| {
            let mut statement =
                connection.prepare("SELECT 1 FROM pragma_table_list(?) WHERE type = 'table'")?;
            let rows = statement
                .query_map(["histories"], |row| row.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok::<_, rusqlite::Error>(rows)
        });
        assert_eq!(rows.unwrap(), vec![1]);
    }

    /// `tests/d1_pragmas.rs` has the ways of a Worker. This one is of `celld d1`.
    #[test]
    fn a_migration_leaves_the_connection_as_it_was() {
        crate::asyncrt::unit_test_runtime();
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir().unwrap();
        open("db", directory.path().join("db").to_str().unwrap()).unwrap();
        let settings = || with("db", |c| sql_settings(c).unwrap()).unwrap();
        let before = settings();
        for (number, end) in [
            "CREATE TABLE t (n CHECK (n > 0)); INSERT INTO t VALUES (-1)",
            "x",
        ]
        .iter()
        .enumerate()
        {
            let mut sql = String::new();
            for (name, on) in SQL_SETTINGS.iter().zip(before) {
                sql += &format!("PRAGMA {name} = {};", !on);
            }
            let request = serde_json::json!({
                "mode": "migrate", "name": number.to_string(), "table": "done", "sql": sql + end,
            });
            let reply = d1_run_json("db", &request.to_string(), &mut []);
            assert_eq!(reply.starts_with(r#"{"ok""#), number == 0, "{reply}");
            assert_eq!(settings(), before, "{reply}");
        }
        close("db");
    }
}

#[cfg(test)]
mod authorizer_tests {
    use super::*;

    thread_local! {
        pub(super) static REFUSE_INSTALL: std::cell::Cell<bool> =
            const { std::cell::Cell::new(false) };
    }

    fn guarded() -> Connection {
        let mut connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE _cf_KV (v)")
            .expect("create the reserved table");
        install_sql_authorizer(&mut connection).unwrap();
        connection
    }

    fn reads_reserved_table(connection: &Connection) -> bool {
        as_user_sql(|| connection.prepare("SELECT v FROM _cf_KV").is_ok())
    }

    #[test]
    fn a_panic_in_an_engine_operation_leaves_the_authorizer_installed() {
        let mut connection = guarded();
        assert!(!reads_reserved_table(&connection));
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            without_sql_authorizer(&mut connection, |connection| {
                assert!(reads_reserved_table(connection));
                panic!("engine operation");
            })
        }))
        .expect_err("the operation panics");
        assert!(!reads_reserved_table(&connection));
    }

    /// The test runs itself again as a child, because the outcome is the end
    /// of the process.
    #[test]
    fn a_refused_reinstall_stops_the_process() {
        const CHILD: &str = "CELLD_TEST_REFUSED_REINSTALL";
        if std::env::var_os(CHILD).is_some() {
            let mut connection = guarded();
            without_sql_authorizer(&mut connection, |_| {
                REFUSE_INSTALL.with(|refuse| refuse.set(true));
            });
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["a_refused_reinstall_stops_the_process", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(
            stderr.contains("could not reinstall the SQL authorizer"),
            "{stderr}"
        );
    }
}

fn authorize_sql(context: rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization {
    use rusqlite::hooks::{AuthAction, Authorization};

    // SQLite calls this while preparing a statement, which makes it the one
    // place that sees everything able to move a schema cookie. See
    // `SchemaCookie`.
    SQL_PREPARES.fetch_add(1, Ordering::Relaxed);

    let prohibited = match context.action {
        // The Attach deny is also the only thing blocking VACUUM and VACUUM
        // INTO: SQLite emits no distinct authorizer action for VACUUM and
        // implements it via an internal ATTACH, which lands here. Relaxing
        // Attach (or raising SQLITE_LIMIT_ATTACHED from 0) silently unblocks
        // whole-file rewrites against a replicating database and, via VACUUM
        // INTO, arbitrary file writes from cell SQL.
        AuthAction::Transaction { .. }
        | AuthAction::Savepoint { .. }
        | AuthAction::Attach { .. }
        | AuthAction::Detach { .. }
        | AuthAction::CreateTempIndex { .. }
        | AuthAction::CreateTempTable { .. }
        | AuthAction::CreateTempTrigger { .. }
        | AuthAction::CreateTempView { .. }
        | AuthAction::DropTempIndex { .. }
        | AuthAction::DropTempTable { .. }
        | AuthAction::DropTempTrigger { .. }
        | AuthAction::DropTempView { .. } => true,
        AuthAction::Pragma {
            pragma_name,
            pragma_value,
        } => !allowed_sql_pragma(pragma_name, pragma_value),
        // A virtual-table module runs native code, so each module needs an
        // explicit entry in this allowlist. vec0 uses ordinary shadow tables,
        // and the reserved-name checks below apply to their table actions.
        AuthAction::CreateVtable { module_name, .. } => {
            !module_name.eq_ignore_ascii_case("fts5")
                && !module_name.eq_ignore_ascii_case("fts5vocab")
                && !module_name.eq_ignore_ascii_case("vec0")
        }
        AuthAction::Function { function_name } => matches!(
            function_name.to_ascii_lowercase().as_str(),
            "load_extension" | "sqlite_version" | "sqlite_source_id"
        ),
        _ => false,
    };
    if prohibited {
        return Authorization::Deny;
    }

    let reserved = match context.action {
        AuthAction::Unknown { arg1, arg2, .. } => {
            arg1.is_some_and(is_reserved_sql_name) || arg2.is_some_and(is_reserved_sql_name)
        }
        AuthAction::CreateIndex {
            index_name,
            table_name,
        }
        | AuthAction::CreateTempIndex {
            index_name,
            table_name,
        }
        | AuthAction::DropIndex {
            index_name,
            table_name,
        }
        | AuthAction::DropTempIndex {
            index_name,
            table_name,
        } => is_reserved_sql_name(index_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::CreateTempTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::DropTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::DropTempTrigger {
            trigger_name,
            table_name,
        } => is_reserved_sql_name(trigger_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateTable { table_name }
        | AuthAction::CreateTempTable { table_name }
        | AuthAction::Delete { table_name }
        | AuthAction::DropTable { table_name }
        | AuthAction::DropTempTable { table_name }
        | AuthAction::Insert { table_name } => is_reserved_sql_name(table_name),
        // ANALYZE is allowed on every table, reserved ones included, which is
        // what workerd does (`sqlite.c++:1104`) and for its reason: a bare
        // `ANALYZE` analyzes all tables, and `PRAGMA optimize` issues one, so
        // name-checking it denies both outright. What ANALYZE writes is
        // `sqlite_stat1` — index names and row counts, not rows — so a
        // reserved table leaks metadata here and no data.
        AuthAction::Analyze { .. } => false,
        AuthAction::CreateView { view_name }
        | AuthAction::CreateTempView { view_name }
        | AuthAction::DropView { view_name }
        | AuthAction::DropTempView { view_name } => is_reserved_sql_name(view_name),
        AuthAction::Read {
            table_name,
            column_name,
        }
        | AuthAction::Update {
            table_name,
            column_name,
        } => is_reserved_sql_name(table_name) || is_reserved_sql_name(column_name),
        AuthAction::AlterTable {
            database_name,
            table_name,
        } => is_reserved_sql_name(database_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateVtable {
            table_name,
            module_name: _,
        }
        | AuthAction::DropVtable {
            table_name,
            module_name: _,
        } => is_reserved_sql_name(table_name),
        AuthAction::Reindex { index_name } => is_reserved_sql_name(index_name),
        _ => false,
    } || context.database_name.is_some_and(is_reserved_sql_name)
        || context.accessor.is_some_and(is_reserved_sql_name);

    if reserved {
        Authorization::Deny
    } else {
        Authorization::Allow
    }
}

/// Run one of the engine's own operations with the SQL authorizer removed.
///
/// The authorizer is what keeps application SQL off celld's own tables, so it
/// is back before anything else can use the connection, also when `callback`
/// panics. If SQLite refuses to take it back the process stops: a connection
/// without it would run the next application statement unrestricted.
fn without_sql_authorizer<T>(
    connection: &mut Connection,
    callback: impl FnOnce(&mut Connection) -> T,
) -> T {
    use rusqlite::hooks::{AuthContext, Authorization};

    struct Reinstall<'a>(&'a mut Connection);

    impl Drop for Reinstall<'_> {
        fn drop(&mut self) {
            if let Err(error) = install_sql_authorizer(self.0) {
                eprintln!("celld: could not reinstall the SQL authorizer: {error}");
                std::process::abort();
            }
        }
    }

    let connection = Reinstall(connection);
    connection
        .0
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .expect("remove the SQL authorizer");
    callback(connection.0)
}

fn install_sql_authorizer(connection: &mut Connection) -> rusqlite::Result<()> {
    #[cfg(test)]
    if authorizer_tests::REFUSE_INSTALL.with(std::cell::Cell::get) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    connection.authorizer(Some(authorize_sql))
}

/// Install sqlite-vec on one cell connection. Other SQLite users in the
/// process do not need the module and must not inherit it through a global
/// `sqlite3_auto_extension` hook.
pub(crate) fn register_vec0_extension(connection: &Connection) -> anyhow::Result<()> {
    type ExtensionInit = unsafe extern "C" fn(
        *mut rusqlite::ffi::sqlite3,
        *mut *mut std::os::raw::c_char,
        *const rusqlite::ffi::sqlite3_api_routines,
    ) -> std::os::raw::c_int;

    // sqlite-vec exposes the symbol as a zero-argument function, although the
    // linked C entry point has SQLite's extension-init signature.
    let initialize = unsafe {
        std::mem::transmute::<*const (), ExtensionInit>(sqlite_vec::sqlite3_vec_init as *const ())
    };
    let mut error = std::ptr::null_mut();
    // SAFETY: `connection` owns a live SQLite handle. sqlite-vec builds with
    // `SQLITE_CORE`, so the entry point uses the linked SQLite API directly
    // and does not read the null extension API table.
    let result = unsafe {
        initialize(
            connection.handle(),
            &mut error,
            std::ptr::null::<rusqlite::ffi::sqlite3_api_routines>(),
        )
    };
    if result == rusqlite::ffi::SQLITE_OK {
        return Ok(());
    }

    let message = if error.is_null() {
        format!("SQLite error {result}")
    } else {
        // SAFETY: an extension error is a NUL-terminated SQLite allocation.
        let message = unsafe { std::ffi::CStr::from_ptr(error) }
            .to_string_lossy()
            .into_owned();
        // SAFETY: sqlite-vec allocated the message with sqlite3_mprintf.
        unsafe { rusqlite::ffi::sqlite3_free(error.cast()) };
        message
    };
    anyhow::bail!("sqlite-vec initialization failed: {message}")
}

/// Open (or replace) the connection for `scope`'s db file.
pub fn open(scope: &str, path: &str) -> anyhow::Result<()> {
    open_with_compat(scope, path, false)
}

pub fn open_with_compat(scope: &str, path: &str, sqlite_vec: bool) -> anyhow::Result<()> {
    open_at_epoch(scope, path, 1, false, None, sqlite_vec)
}

/// Every connection to a database that was paged in goes through its `vfs`.
fn connect(path: impl AsRef<std::path::Path>, vfs: Option<&str>) -> rusqlite::Result<Connection> {
    let connection = match vfs {
        Some(vfs) => celld_ltx::paged_vfs::connect(path, Default::default(), vfs)?,
        None => Connection::open(path)?,
    };
    connection.busy_timeout(LOCK_WAIT)?;
    Ok(connection)
}

/// How long a statement waits for the lock of the database. Only the replicator
/// takes it beside the object: for a checkpoint, in which it copies the end of the
/// WAL to a file and syncs that. A disk that stalls keeps it for longer than the 5
/// seconds that rusqlite waits, and the application then read "database is locked".
pub(crate) const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// Open a production cell database with the epoch that authorized the
/// activation. A paged restore leaves the file sparse behind a fault-in VFS,
/// so the activation's `vfs` must reach every connection: a plain open reads
/// the holes as zeros and SQLite reports a malformed database.
pub(crate) fn open_at_epoch(
    scope: &str,
    path: &str,
    epoch: u64,
    replicated_wake: bool,
    vfs: Option<&str>,
    sqlite_vec: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(epoch > 0, "a cell activation epoch must be positive");
    let connection = connect(path, vfs)?;
    finish_open(
        scope,
        connection,
        epoch,
        replicated_wake,
        sqlite_vec,
        StorageBacking::File {
            path: path.to_string(),
            vfs: vfs.map(str::to_string),
            root_scope: scope.to_string(),
            facet_path: Vec::new(),
        },
    )
}

#[cfg(celld_internal_tests)]
pub fn open_with_fault_vfs_for_test(scope: &str, path: &str) -> anyhow::Result<()> {
    finish_open(
        scope,
        crate::fault::open_database(path)?,
        1,
        true,
        false,
        StorageBacking::File {
            path: path.to_string(),
            vfs: None,
            root_scope: scope.to_string(),
            facet_path: Vec::new(),
        },
    )
}

/// Keep the text of a REAL as every cell so far has stored it.
///
/// SQLite before 3.52 wrote 15 significant digits, and 17 since: `0.1 + 0.2`
/// becomes `0.30000000000000004` and no longer `0.3`. An index or a generated
/// column over such a text then holds keys that the expression does not
/// produce any more. A lookup misses the row, and a node of the version before
/// answers its UPDATE with "database disk image is malformed". Two versions
/// serve one bucket during each deployment and after a rollback.
///
/// SQLite 3.55 ignores this option, so a move to it needs an answer for these
/// indexes first. The test below fails then.
fn keep_real_text(connection: &Connection) -> anyhow::Result<()> {
    const DIGITS: std::ffi::c_int = 15;
    let mut digits: std::ffi::c_int = 0;
    // SAFETY: the connection is live, and the option takes an int and a
    // pointer to an int. No statement has run on the connection yet.
    let result = unsafe {
        rusqlite::ffi::sqlite3_db_config(
            connection.handle(),
            rusqlite::ffi::SQLITE_DBCONFIG_FP_DIGITS,
            DIGITS,
            &mut digits as *mut std::ffi::c_int,
        )
    };
    anyhow::ensure!(
        result == rusqlite::ffi::SQLITE_OK && digits == DIGITS,
        "failed to set the digits of a REAL as text"
    );
    Ok(())
}

#[cfg(test)]
mod real_text_tests {
    use super::*;

    /// The key that SQLite 3.45 wrote into an index over `CAST(n AS TEXT)`.
    #[test]
    fn the_text_of_a_real_keeps_its_15_digits() {
        let scope = "real-text";
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cell.db");
        let cells = Cells::default();
        let _installed = cells.install();
        open(scope, path.to_str().unwrap()).unwrap();
        let text = with(scope, |connection| {
            connection
                .query_row("SELECT CAST(0.1 + 0.2 AS TEXT)", [], |row| {
                    row.get::<_, String>(0)
                })
                .unwrap()
        });
        assert_eq!(text.as_deref(), Some("0.3"));
        close(scope);
    }
}

/// What a connection needs before its first statement. Each one that runs the SQL of an
/// application goes through this and [`guard_sql`].
pub(crate) fn guard_engine(c: &Connection, sqlite_vec: bool) -> anyhow::Result<()> {
    // SQLite's default lookaside arena reserves 48 KiB for every connection.
    // A worker keeps one connection for every resident cell, so the arenas
    // consume 48 MiB per 1,024 cells even when the application does no SQL.
    // General allocations preserve the same behavior and measured hot-read
    // throughput stays within 2%, so density is more valuable than the arena.
    //
    // SAFETY: `c` owns a live connection, and no SQLite operation has run on
    // it yet. SQLite can replace lookaside only while no slot is in use.
    let result = unsafe {
        rusqlite::ffi::sqlite3_db_config(
            c.handle(),
            rusqlite::ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            0,
            0,
        )
    };
    anyhow::ensure!(
        result == rusqlite::ffi::SQLITE_OK,
        "failed to disable SQLite lookaside"
    );
    celld_ltx::sql_stack::guard();
    keep_real_text(c)?;
    if sqlite_vec {
        register_vec0_extension(c)?;
    }
    Ok(())
}

/// The limits and the authorizer of the SQL of an application. The statements of celld
/// on this connection come before it, or take the authorizer away.
pub(crate) fn guard_sql(c: &mut Connection) -> anyhow::Result<()> {
    // Match Workerd's SQLite security budgets. Applying native connection
    // limits once here avoids request-path parsing and keeps rejected queries
    // from consuming unbounded parser, VDBE, or expression resources.
    // SAFETY: `c` owns a live SQLite connection for the duration of this call.
    unsafe {
        let database = c.handle();
        for (category, limit) in [
            (rusqlite::ffi::SQLITE_LIMIT_LENGTH, 2_200_000),
            (rusqlite::ffi::SQLITE_LIMIT_SQL_LENGTH, 100_000),
            (rusqlite::ffi::SQLITE_LIMIT_COLUMN, 100),
            (rusqlite::ffi::SQLITE_LIMIT_EXPR_DEPTH, 100),
            (rusqlite::ffi::SQLITE_LIMIT_COMPOUND_SELECT, 5),
            (rusqlite::ffi::SQLITE_LIMIT_VDBE_OP, 25_000),
            (rusqlite::ffi::SQLITE_LIMIT_FUNCTION_ARG, 127),
            (rusqlite::ffi::SQLITE_LIMIT_ATTACHED, 0),
            (rusqlite::ffi::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 50),
            (rusqlite::ffi::SQLITE_LIMIT_VARIABLE_NUMBER, 100),
            (rusqlite::ffi::SQLITE_LIMIT_TRIGGER_DEPTH, 10),
            (rusqlite::ffi::SQLITE_LIMIT_WORKER_THREADS, 0),
        ] {
            rusqlite::ffi::sqlite3_limit(database, category, limit);
        }
    }
    install_sql_authorizer(c)?;
    Ok(())
}

/// As [`guard_sql`], for a connection that only reads.
///
/// SQLite says what a statement does while it prepares it, and a PRAGMA can act already
/// then, also behind EXPLAIN. So only what is known to read is allowed.
pub(crate) fn guard_reads(c: &mut Connection) -> anyhow::Result<()> {
    guard_sql(c)?;
    c.authorizer(Some(authorize_read))?;
    Ok(())
}

fn authorize_read(context: rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization {
    use rusqlite::hooks::{AuthAction, Authorization};
    let reads = match context.action {
        AuthAction::Select
        | AuthAction::Read { .. }
        | AuthAction::Recursive
        | AuthAction::Function { .. } => true,
        AuthAction::Pragma {
            pragma_name,
            pragma_value,
        } => match pragma_name.to_ascii_lowercase().as_str() {
            "optimize" => false,
            // Without a value these say how the connection is set.
            name if SQL_SETTINGS.contains(&name) => pragma_value.is_none(),
            _ => true,
        },
        _ => false,
    };
    match reads {
        true => authorize_sql(context),
        false => Authorization::Deny,
    }
}

fn finish_open(
    scope: &str,
    mut c: Connection,
    epoch: u64,
    replicated_wake: bool,
    sqlite_vec: bool,
    backing: StorageBacking,
) -> anyhow::Result<()> {
    guard_engine(&c, sqlite_vec)?;
    schema(&c)?;
    if replicated_wake {
        wake_record::initialize(&c, scope, epoch)?;
    }
    guard_sql(&mut c)?;
    statement_limit::install(&mut c)?;
    // rusqlite's default holds 16 statements; the KV texts plus a cell's
    // few hot user statements fit in 64 without evicting each other.
    c.set_prepared_statement_cache_capacity(64);
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
    if let StorageBacking::Embedded { root_scope, .. } = &backing {
        let root = root_scope.clone();
        cells(|c| c.facet_roots.borrow_mut().insert(scope.to_string(), root));
    }
    dbs(|d| {
        d.borrow_mut().insert(
            scope.to_string(),
            OpenCell {
                connection: c,
                epoch,
                replicated_wake,
                backing,
                published_position: None,
                before_transaction: 0,
                commits: None,
                watched: false,
                used_ms: std::cell::Cell::new(crate::asyncrt::mono_ms()),
                transaction_event: None,
            },
        )
    });
    Ok(())
}

/// The last use of each database of this isolate and the bytes in its page cache.
pub(crate) fn page_caches() -> Vec<(u64, u64)> {
    dbs(|databases| {
        let databases = databases.borrow();
        let caches = databases.values().map(|cell| {
            let (mut bytes, mut highest) = (0, 0);
            // SAFETY: the handle belongs to this live connection, and SQLite
            // keeps no pointer.
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    cell.connection.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_USED,
                    &mut bytes,
                    &mut highest,
                    0,
                )
            };
            (cell.used_ms.get(), bytes.try_into().unwrap_or(0))
        });
        caches.collect()
    })
}

/// Give back the page caches of the databases of this isolate that nobody has
/// used since `before_ms`. SQLite keeps the pages that are in use or still have
/// to be written, and reads the others again from the file.
///
/// A common limit in SQLite (`sqlite3_soft_heap_limit64`) does not do this: each
/// connection takes pages from itself alone, so the idle ones keep theirs and the
/// one that works gets none.
pub(crate) fn release_idle_page_caches(before_ms: u64) {
    dbs(|databases| {
        for cell in databases.borrow().values() {
            if cell.used_ms.get() < before_ms {
                // SAFETY: the handle belongs to this live connection.
                unsafe { rusqlite::ffi::sqlite3_db_release_memory(cell.connection.handle()) };
            }
        }
    })
}

/// What the page caches of all connections of the process hold, those of the
/// replication as well.
pub(crate) fn page_cache_bytes() -> u64 {
    let (mut bytes, mut highest) = (0, 0);
    // SAFETY: SQLite writes the two numbers and keeps no pointer.
    let result = unsafe {
        rusqlite::ffi::sqlite3_status64(
            rusqlite::ffi::SQLITE_STATUS_PAGECACHE_OVERFLOW,
            &mut bytes,
            &mut highest,
            0,
        )
    };
    match result {
        rusqlite::ffi::SQLITE_OK => bytes.try_into().unwrap_or(0),
        _ => 0,
    }
}

/// The facets of `root` this isolate holds: a facet of the root's own
/// class runs beside it, and leaves with it.
pub(crate) fn embedded_facets(root: &str) -> Vec<String> {
    dbs(|d| {
        d.borrow()
            .iter()
            .filter(|(_, cell)| {
                matches!(&cell.backing, StorageBacking::Embedded { root_scope, .. }
                    if root_scope == root)
            })
            .map(|(scope, _)| scope.clone())
            .collect()
    })
}

/// Drop `scope`'s connection (evict) so the replicator can release the
/// file.
pub fn close(scope: &str) {
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
    cells(|c| c.facet_roots.borrow_mut().remove(scope));
    cells(|c| c.schema_cookies.borrow_mut().remove(scope));
    dbs(|d| d.borrow_mut().remove(scope));
    active_alarms(|alarms| alarms.borrow_mut().remove(scope));
    alarm_moves(|moves| {
        moves.borrow_mut().remove(scope);
    });
    alarm_dirty(|dirty| {
        dirty.borrow_mut().remove(scope);
    });
}

fn with<T>(scope: &str, f: impl FnOnce(&Connection) -> T) -> Option<T> {
    dbs(|d| {
        d.borrow().get(scope).map(|cell| {
            cell.used();
            f(&cell.connection)
        })
    })
}

fn with_mut<T>(scope: &str, f: impl FnOnce(&mut Connection) -> T) -> Option<T> {
    dbs(|d| {
        d.borrow_mut().get_mut(scope).map(|cell| {
            cell.used();
            f(&mut cell.connection)
        })
    })
}

/// Return the epoch installed with the active cell database.
pub(crate) fn activation_epoch(scope: &str) -> Option<u64> {
    dbs(|d| d.borrow().get(scope).map(|cell| cell.epoch))
}

/// The identity a facet of `scope` inherits, including the root cell's gate
/// sample. A file-backed cell samples its own connection here, which is the
/// only place a position in the root cell's space can be read; an embedded
/// scope passes on the sample it was given, because its isolate cannot take
/// one.
pub(crate) fn storage_identity(scope: &str) -> anyhow::Result<Option<StorageIdentity>> {
    let sample = write_position(scope)?;
    let observed = observed_position(scope, sample);
    Ok(dbs(|databases| {
        databases.borrow().get(scope).map(|cell| {
            let (root_path, root_vfs, root_scope, facet_path, root_position, root_observed) =
                match &cell.backing {
                    StorageBacking::File {
                        path,
                        vfs,
                        root_scope,
                        facet_path,
                    } => (
                        path.clone(),
                        vfs.clone(),
                        root_scope.clone(),
                        facet_path.clone(),
                        sample.unwrap_or(0),
                        observed,
                    ),
                    StorageBacking::Embedded {
                        root_path,
                        root_vfs,
                        root_scope,
                        facet_path,
                        root_position,
                        root_observed,
                        ..
                    } => (
                        root_path.clone(),
                        root_vfs.clone(),
                        root_scope.clone(),
                        facet_path.clone(),
                        *root_position,
                        *root_observed,
                    ),
                };
            StorageIdentity {
                root_path,
                root_vfs,
                root_scope,
                facet_path,
                epoch: cell.epoch,
                root_position,
                root_observed,
            }
        })
    }))
}

/// The gate an event of `scope` must pass, when `scope` is an embedded facet.
/// `None` for a cell, which gates against itself.
pub(crate) fn embedded_root_gate(scope: &str) -> Option<RootGate> {
    dbs(|databases| {
        let databases = databases.borrow();
        let cell = databases.get(scope)?;
        let StorageBacking::Embedded {
            stream,
            root_scope,
            root_position,
            root_observed,
            ..
        } = &cell.backing
        else {
            return None;
        };
        Some(RootGate {
            cell: root_scope.clone(),
            stream: stream.clone(),
            epoch: cell.epoch,
            position: *root_position,
            observed: *root_observed,
        })
    })
}

/// The opening of the facet `scope` in this isolate, while it is open.
pub(crate) fn facet_opening(scope: &str) -> Option<u64> {
    dbs(|databases| match &databases.borrow().get(scope)?.backing {
        StorageBacking::Embedded { opening, .. } => Some(*opening),
        StorageBacking::File { .. } => None,
    })
}

/// The facets open in this isolate below the facet at `facet_path` of `root`,
/// deepest first, so each closes before its parent.
pub(crate) fn embedded_facets_below(root: &str, facet_path: &[String]) -> Vec<String> {
    dbs(|databases| {
        let databases = databases.borrow();
        let mut below: Vec<(usize, String)> = databases
            .iter()
            .filter_map(|(scope, cell)| match &cell.backing {
                StorageBacking::Embedded {
                    root_scope,
                    facet_path: path,
                    ..
                } if root_scope == root
                    && path.len() > facet_path.len()
                    && path.starts_with(facet_path) =>
                {
                    Some((path.len(), scope.clone()))
                }
                _ => None,
            })
            .collect();
        below.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        below.into_iter().map(|(_, scope)| scope).collect()
    })
}

/// Take the root cell's gate sample of a facet that is already open, so the
/// egress of this call is held against what the root cell had committed when
/// the call left it, not against what it had committed when the facet first
/// opened. A parent at another epoch is not refreshed: the facet belongs to
/// the activation it opened in, and a ticket that named the new epoch could
/// acknowledge a write the reset that ended the old one discarded.
pub(crate) fn refresh_embedded_root(scope: &str, parent: &StorageIdentity) {
    dbs(|databases| {
        let mut databases = databases.borrow_mut();
        let Some(cell) = databases.get_mut(scope) else {
            return;
        };
        if cell.epoch != parent.epoch {
            return;
        }
        if let StorageBacking::Embedded {
            root_position,
            root_observed,
            ..
        } = &mut cell.backing
        {
            *root_position = parent.root_position;
            *root_observed = parent.root_observed;
        }
    });
}

fn owned_sqlite_data(bytes: &[u8]) -> anyhow::Result<rusqlite::serialize::OwnedData> {
    let pointer = unsafe { rusqlite::ffi::sqlite3_malloc64(bytes.len() as u64) }.cast::<u8>();
    let pointer = std::ptr::NonNull::new(pointer)
        .ok_or_else(|| anyhow::anyhow!("allocate an embedded facet database"))?;
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), pointer.as_ptr(), bytes.len());
        Ok(rusqlite::serialize::OwnedData::from_raw_nonnull(
            pointer,
            bytes.len(),
        ))
    }
}

/// Open a facet's own database file, which `crate::facet_streams`
/// activated. A facet from before facets had streams of their own
/// kept its database as an image in a row of its root's `_cf_FACETS`; a
/// stream replication did not restore takes that image as its first content.
pub(crate) fn open_embedded(
    scope: &str,
    parent: &StorageIdentity,
    name: &str,
    file: &crate::facet_streams::FacetFile,
    sqlite_vec: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(parent.facet_path.len() < 3, "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
    let mut facet_path = parent.facet_path.clone();
    facet_path.push(name.to_string());
    let stream = crate::engine_api::facet_cell(&parent.root_scope, &facet_path);
    let mut connection = connect(&file.path, file.vfs.as_deref())?;
    let empty = connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))? == 0;
    if !file.restored && empty {
        let legacy = serde_json::to_string(&facet_path)?;
        let root = connect(&parent.root_path, parent.root_vfs.as_deref())?;
        let image = root
            .query_row(
                "SELECT image FROM _cf_FACETS WHERE scope=?1 AND path=?2",
                rusqlite::params![parent.root_scope, legacy],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        if let Some(image) = image {
            let mut source = Connection::open_in_memory()?;
            source.deserialize(rusqlite::MAIN_DB, owned_sqlite_data(&image)?, true)?;
            rusqlite::backup::Backup::new(&source, &mut connection)?
                .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
                .context("import the facet's legacy image")?;
        }
    }
    schema(&connection)?;
    // Each run of a facet has its own scope, so a continuation from an
    // aborted instance cannot enter its replacement. The database is one
    // logical facet, so its rows move to this run's scope before
    // application code can read them.
    let transaction = connection.unchecked_transaction()?;
    for table in ["_cf_KV", "_cf_ALARM", "_cf_METADATA"] {
        transaction.execute(&format!("UPDATE {table} SET scope=?1"), [scope])?;
    }
    transaction.commit()?;
    finish_open(
        scope,
        connection,
        parent.epoch,
        false,
        sqlite_vec,
        StorageBacking::Embedded {
            stream,
            opening: NEXT_FACET_OPENING.fetch_add(1, Ordering::Relaxed),
            root_path: parent.root_path.clone(),
            root_vfs: parent.root_vfs.clone(),
            root_scope: parent.root_scope.clone(),
            facet_path,
            root_position: parent.root_position,
            root_observed: parent.root_observed,
        },
    )
}

/// Delete the legacy `_cf_FACETS` images of a facet and every facet below it,
/// so a deleted facet cannot import its old image when it is recreated.
pub(crate) fn delete_legacy_facet(parent: &StorageIdentity, name: &str) -> anyhow::Result<()> {
    let mut facet_path = parent.facet_path.clone();
    facet_path.push(name.to_string());
    let mut root = connect(&parent.root_path, parent.root_vfs.as_deref())?;
    let paths = {
        let mut statement = root.prepare("SELECT path FROM _cf_FACETS WHERE scope=?1")?;
        let rows = statement.query_map([&parent.root_scope], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let transaction = root.transaction()?;
    for path in paths {
        let candidate: Vec<String> = serde_json::from_str(&path)?;
        if candidate.starts_with(&facet_path) {
            transaction.execute(
                "DELETE FROM _cf_FACETS WHERE scope=?1 AND path=?2",
                rusqlite::params![parent.root_scope, path],
            )?;
        }
    }
    transaction.commit()?;
    Ok(())
}

static NEXT_BATCH_SAVEPOINT: AtomicU64 = AtomicU64::new(1);
static NEXT_FACET_OPENING: AtomicU64 = AtomicU64::new(1);
static NEXT_SYNC_LIST_CURSOR: AtomicU64 = AtomicU64::new(1);
static NEXT_SQL_CURSOR: AtomicU64 = AtomicU64::new(1);

fn with_batch_savepoint<T>(
    connection: &mut Connection,
    callback: impl FnOnce(&Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    without_sql_authorizer(connection, |connection| {
        let sequence = NEXT_BATCH_SAVEPOINT.fetch_add(1, Ordering::Relaxed);
        let name = format!("cells_batch_{sequence}");
        connection.execute_batch(&format!("SAVEPOINT {name};"))?;
        match callback(connection) {
            Ok(value) => {
                connection.execute_batch(&format!("RELEASE {name};"))?;
                Ok(value)
            }
            Err(error) => {
                let _ = connection.execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name};"));
                Err(error)
            }
        }
    })
}

pub(crate) fn json_to_sql(v: &serde_json::Value) -> rusqlite::types::Value {
    use rusqlite::types::Value;
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Integer(*b as i64),
        serde_json::Value::Number(n) if n.is_i64() => Value::Integer(n.as_i64().unwrap()),
        serde_json::Value::Number(n) => Value::Real(n.as_f64().unwrap_or(0.0)),
        serde_json::Value::String(s) => Value::Text(s.clone()),
        serde_json::Value::Object(o) if o.contains_key("__celld_bytes") => {
            let bytes = o
                .get("__celld_bytes")
                .and_then(|v| v.as_array())
                .map(|values| {
                    values
                        .iter()
                        .filter_map(|v| v.as_u64().map(|n| n as u8))
                        .collect()
                })
                .unwrap_or_default();
            Value::Blob(bytes)
        }
        _ => Value::Null,
    }
}

/// A TEXT value that is not UTF-8 decodes with replacement, as workerd
/// decodes it; the stored bytes do not change.
fn sql_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn vref_to_json(v: rusqlite::types::ValueRef) -> serde_json::Value {
    use rusqlite::types::ValueRef;
    match v {
        ValueRef::Null => serde_json::Value::Null,
        ValueRef::Integer(i) => serde_json::json!(i),
        ValueRef::Real(f) => serde_json::json!(f),
        ValueRef::Text(bytes) => serde_json::Value::String(sql_text(bytes)),
        ValueRef::Blob(b) => serde_json::json!({ "__celld_bytes": b }),
    }
}

fn total_changes(connection: &Connection) -> u64 {
    // SAFETY: `handle()` belongs to this live connection and SQLite only reads
    // its monotonically increasing completed-write counter.
    unsafe { total_changes_for_handle(connection.handle()) }
}

fn has_uncommitted_write(connection: &Connection) -> bool {
    // SAFETY: the handle belongs to the live connection, and "main" names
    // the database whose pages the facet image covers.
    unsafe {
        rusqlite::ffi::sqlite3_txn_state(connection.handle(), c"main".as_ptr())
            == rusqlite::ffi::SQLITE_TXN_WRITE
    }
}

/// The schema cookie, which every DDL statement increments. `total_changes`
/// counts only row changes, so a handler whose sole mutation is `deleteAll()`
/// (a `DROP TABLE` sweep) or user DDL would otherwise look read-only to the
/// output gate and be acknowledged with no durability proof — workerd
/// explicitly forces confirmation on deleteAll (actor-sqlite.c++:863).
///
/// Read under the normal authorizer (`schema_version` is allowlisted
/// read-only for exactly this) and with a fresh statement, never a cached
/// one: this runs from egress paths that can overlap an active cursor, where
/// toggling the authorizer or borrowing the statement cache is not safe.
fn schema_version(connection: &Connection) -> u64 {
    // Through the statement cache: the output gate reads the cookie after
    // every write, and a fresh `PRAGMA` per read was one SQL compilation
    // per write request.
    connection
        .prepare_cached("PRAGMA schema_version")
        .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
        .unwrap_or(0) as u64
}

/// The cell's committed-write position: SQLite's total completed row changes,
/// data version, and schema cookie, monotonic for the life of the activation.
/// The output gate samples it around a handler to tell a write from a read.
/// The data version detects a legacy facet image deleted through a second
/// connection, and the cookie makes DDL-only mutations count as writes.
/// Widened only after the gated-frame flush learned to outlive its dispatch —
/// before that, counting DDL turned every lazily-CREATE-ing connect handler
/// into a "writer" whose held frames were silently lost. `None` when the scope
/// has no open connection (a Worker with no Durable Object storage).
pub fn write_position(scope: &str) -> anyhow::Result<Option<u64>> {
    with(scope, ensure_no_unfinished_write_cursor).transpose()?;
    Ok(committed_position(scope))
}

/// The position without the rows of a transaction that is still open. Counted
/// there, the proof of an output that leaves during the transaction would also
/// cover its commit, which nothing has replicated.
fn committed_position(scope: &str) -> Option<u64> {
    dbs(|d| {
        let cells = d.borrow();
        let cell = cells.get(scope)?;
        cell.used();
        Some(if cell.connection.is_autocommit() {
            fingerprint(scope, &cell.connection)
        } else {
            cell.before_transaction
        })
    })
}

/// Tell the replicator of each commit from the first event on.
pub(crate) fn tell_commits(scope: &str, commits: Option<Arc<CommitSignal>>) {
    dbs(|d| {
        if let Some(cell) = d.borrow_mut().get_mut(scope) {
            cell.commits = commits;
        }
    });
}

/// Whether nothing was committed here but what celld itself wrote to activate the
/// cell, which no reader waits for.
pub(crate) fn is_untouched(scope: &str) -> bool {
    committed_position(scope).is_some_and(|position| {
        let published = dbs(|d| d.borrow().get(scope)?.published_position);
        published.is_none_or(|published| position <= published)
    })
}

/// This connection reopens a database that holds a commit without a proof, which
/// the runtime before it made after its last output. Count from nothing, so that
/// the first reader asks for the proof.
pub(crate) fn reopened_unproven(scope: &str) {
    dbs(|d| {
        if let Some(cell) = d.borrow_mut().get_mut(scope) {
            cell.published_position = Some(0);
        }
    });
}

fn fingerprint(scope: &str, connection: &Connection) -> u64 {
    total_changes(connection) + data_version(connection) + schema_cookie(scope, connection)
}

/// A `RETURNING` cursor runs its write during the first step but holds the
/// implicit transaction open until the cursor finishes, so the rows it
/// returns and the change counter both precede the commit. An output that
/// samples here would be acknowledged by a capture that cannot contain the
/// write, and a crash then restores the value the client was told was gone.
/// Explicit transactions deliberately permit I/O before commit; an
/// unfinished implicit cursor must finish before output instead. Read
/// cursors hold no write transaction and stay lazy.
fn ensure_no_unfinished_write_cursor(connection: &Connection) -> anyhow::Result<()> {
    anyhow::ensure!(
        !connection.is_autocommit() || !has_uncommitted_write(connection),
        "cannot publish storage with an unfinished SQL write cursor; \
         consume its rows before output or storage.sync()"
    );
    Ok(())
}

/// The committed-write position an event starts at. The first sample of an
/// activation is also the cell's published baseline: `observed_position`
/// reports nothing at or below it. Entry records a baseline, not an output
/// promise, so a write cursor an earlier event retained does not stop the
/// event that finishes it.
pub fn event_start_position(scope: &str) -> Option<u64> {
    let position = committed_position(scope)?;
    dbs(|d| {
        if let Some(cell) = d.borrow_mut().get_mut(scope) {
            cell.published_position.get_or_insert(position);
            // From the first event on. What celld itself wrote before it can be
            // written again, and an object that is only read uploads nothing.
            if let Some(commits) = cell.commits.as_ref().filter(|_| !cell.watched) {
                commit_signal::watch(&cell.connection, commits);
                cell.watched = true;
            }
        }
    });
    Some(position)
}

/// The position a read-only answer observed, given `sample` from
/// `write_position`: the sample when a handler advanced it past the cell's
/// published baseline, and `None` otherwise. The caller samples once and
/// derives the write position from the same value, so the two cannot
/// disagree.
pub fn observed_position(scope: &str, sample: Option<u64>) -> Option<u64> {
    let position = sample?;
    let published = dbs(|d| {
        d.borrow()
            .get(scope)
            .and_then(|cell| cell.published_position)
    });
    match published {
        Some(published) if position <= published => None,
        _ => Some(position),
    }
}

fn data_version(connection: &Connection) -> u64 {
    connection
        .prepare_cached("PRAGMA data_version")
        .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
        .unwrap_or(0) as u64
}

/// What `storage.sync()` samples in its turn, read together from one open
/// connection. A ticket built from the position alone would name a position
/// without its epoch, which a reset can satisfy at the wrong epoch, or a
/// position inside an open transaction, which no proof can cover.
pub struct SyncSample {
    /// Whether the connection is inside an explicit `transaction()` or
    /// `transactionSync()`. Application SQL cannot open one: the authorizer
    /// refuses `BEGIN` and `SAVEPOINT`, and the batch savepoints this module
    /// takes never outlive the op that took them. So a connection outside
    /// autocommit is exactly a storage transaction a handler has not
    /// finished.
    pub in_transaction: bool,
    /// The cell's committed-write position, as `write_position` reports it.
    pub position: u64,
    /// The activation epoch the connection was installed with.
    pub epoch: u64,
}

/// The `storage.sync()` sample, or `None` when the scope has no open
/// connection.
pub fn sync_sample(scope: &str) -> anyhow::Result<Option<SyncSample>> {
    dbs(|d| {
        d.borrow()
            .get(scope)
            .map(|cell| {
                ensure_no_unfinished_write_cursor(&cell.connection)?;
                Ok(SyncSample {
                    in_transaction: !cell.connection.is_autocommit(),
                    position: total_changes(&cell.connection)
                        + schema_cookie(scope, &cell.connection),
                    epoch: cell.epoch,
                })
            })
            .transpose()
    })
}

/// The cell's schema cookie, re-read only when something could have moved it.
fn schema_cookie(scope: &str, connection: &Connection) -> u64 {
    let changes = total_changes(connection);
    let prepares = SQL_PREPARES.load(Ordering::Relaxed);
    let cached = cells(|c| {
        c.schema_cookies
            .borrow()
            .get(scope)
            .filter(|seen| seen.changes == changes && seen.prepares == prepares)
            .map(|seen| seen.cookie)
    });
    if let Some(cookie) = cached {
        return cookie;
    }
    let cookie = schema_version(connection);
    // Read the counter *after* the pragma, not before: preparing it calls
    // the authorizer too, so a count taken beforehand is already stale by
    // the time it is stored and every later sample misses.
    let prepares = SQL_PREPARES.load(Ordering::Relaxed);
    cells(|c| {
        c.schema_cookies.borrow_mut().insert(
            scope.to_string(),
            SchemaCookie {
                cookie,
                changes,
                prepares,
            },
        )
    });
    cookie
}

unsafe fn total_changes_for_handle(database: *mut rusqlite::ffi::sqlite3) -> u64 {
    rusqlite::ffi::sqlite3_total_changes64(database) as u64
}

pub enum StoredValue {
    LegacyJson(String),
    V8(Vec<u8>),
}

fn stored_value(value: rusqlite::types::ValueRef<'_>) -> StoredValue {
    match value {
        rusqlite::types::ValueRef::Blob(bytes) => StoredValue::V8(bytes.to_vec()),
        rusqlite::types::ValueRef::Text(bytes) => {
            StoredValue::LegacyJson(String::from_utf8_lossy(bytes).into_owned())
        }
        value => StoredValue::LegacyJson(vref_to_json(value).to_string()),
    }
}

/// (column names, result rows, rows written) from a cell SQL exec.
type SqlExec = (Vec<String>, Vec<Vec<serde_json::Value>>, u64);

/// Run SQL on the cell's own SQLite (the DO `ctx.storage.sql` API). Cloudflare
/// accepts schema batches in one `exec()` call, so execute multi-statement,
/// parameter-free input as a batch. Queries and parameterized statements still
/// use a prepared statement so their cursor rows are returned.
pub fn sql_exec(scope: &str, query: &str, binds: &[serde_json::Value]) -> Result<SqlExec, String> {
    require_sql_healthy(scope)?;
    let run = with(scope, |c| {
        as_user_sql(|| {
            let changes_before = total_changes(c);
            if binds.is_empty() && query.matches(';').count() > 1 {
                c.execute_batch(query).map_err(|e| e.to_string())?;
                return Ok((
                    Vec::new(),
                    Vec::new(),
                    total_changes(c).saturating_sub(changes_before),
                ));
            }
            let mut stmt = c.prepare(query).map_err(|e| e.to_string())?;
            let cols: Vec<String> = stmt.column_names().map(|s| s.to_string()).collect();
            let n = cols.len();
            let params = rusqlite::params_from_iter(binds.iter().map(json_to_sql));
            let mut rows = stmt.query(params).map_err(|e| e.to_string())?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let mut r = Vec::with_capacity(n);
                for i in 0..n {
                    r.push(vref_to_json(row.get_ref(i).map_err(|e| e.to_string())?));
                }
                out.push(r);
            }
            drop(rows);
            drop(stmt);
            Ok((cols, out, total_changes(c).saturating_sub(changes_before)))
        })
    });
    run.unwrap_or_else(|| Err(format!("no db for {scope}")))
}

/// Execute every complete statement at the front of `input`, returning the
/// untouched suffix beginning with the first incomplete statement. SQLite's
/// own parser determines statement boundaries, including trigger bodies and
/// semicolons inside strings. Rows are stepped and discarded without crossing
/// the V8 boundary.
pub fn sql_ingest(scope: &str, input: &str) -> Result<(String, u64, u64), String> {
    require_sql_healthy(scope)?;
    let sql = CString::new(input).map_err(|error| error.to_string())?;
    let result = with(scope, |connection| -> anyhow::Result<_> {
        // Application SQL, exactly like `sql_exec`: the `_cf_` reservation
        // must hold here too, or the ingest path is a way around it.
        as_user_sql(|| {
            // SAFETY: `sql` remains alive for the entire loop. Every prepared
            // statement is finalized on all paths, and SQLite's tail points within
            // the same NUL-terminated allocation.
            unsafe {
                let database = connection.handle();
                let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
                let start = sql.as_ptr();
                let mut source = start;
                let changes_before = total_changes_for_handle(database);
                let mut statement_count = 0_u64;

                loop {
                    let offset = source.offset_from(start) as usize;
                    let remainder = input
                        .get(offset..)
                        .ok_or_else(|| anyhow::anyhow!("SQLite returned an invalid SQL tail"))?;
                    let mut statement = std::ptr::null_mut();
                    let mut tail = std::ptr::null();
                    let prepare = rusqlite::ffi::sqlite3_prepare_v2(
                        database,
                        source,
                        -1,
                        &mut statement,
                        &mut tail,
                    );
                    if prepare != rusqlite::ffi::SQLITE_OK {
                        if !statement.is_null() {
                            rusqlite::ffi::sqlite3_finalize(statement);
                        }
                        if rusqlite::ffi::sqlite3_complete(source) == 0 {
                            return Ok((
                                remainder.to_string(),
                                total_changes_for_handle(database).saturating_sub(changes_before),
                                statement_count,
                            ));
                        }
                        return Err(sqlite_operation_failure(
                            scope,
                            database,
                            started_in_transaction,
                            prepare,
                            "prepare ingested SQL",
                        ));
                    }
                    if statement.is_null() {
                        return Ok((
                            remainder.to_string(),
                            total_changes_for_handle(database).saturating_sub(changes_before),
                            statement_count,
                        ));
                    }
                    if tail.is_null() || tail < source {
                        rusqlite::ffi::sqlite3_finalize(statement);
                        return Err(anyhow::anyhow!("SQLite returned an invalid SQL tail"));
                    }

                    let consumed_length = tail.offset_from(source) as usize;
                    let consumed = CString::new(std::slice::from_raw_parts(
                        source.cast::<u8>(),
                        consumed_length,
                    ))?;
                    if rusqlite::ffi::sqlite3_complete(consumed.as_ptr()) == 0 {
                        rusqlite::ffi::sqlite3_finalize(statement);
                        return Ok((
                            remainder.to_string(),
                            total_changes_for_handle(database).saturating_sub(changes_before),
                            statement_count,
                        ));
                    }

                    let limited = statement_limit::start(statement);
                    loop {
                        let step = crate::lock_wait::step(statement);
                        match step {
                            rusqlite::ffi::SQLITE_ROW => {}
                            rusqlite::ffi::SQLITE_DONE => break,
                            _ => {
                                let error = sqlite_operation_failure(
                                    scope,
                                    database,
                                    started_in_transaction,
                                    step,
                                    "step ingested SQL",
                                );
                                rusqlite::ffi::sqlite3_finalize(statement);
                                return Err(error);
                            }
                        }
                    }
                    drop(limited);
                    rusqlite::ffi::sqlite3_finalize(statement);
                    statement_count += 1;
                    source = tail;
                }
            }
        })
    });
    result
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
        .map_err(|error| error.to_string())
}

unsafe fn sql_cursor_columns(statement: *mut rusqlite::ffi::sqlite3_stmt) -> Vec<String> {
    let count = rusqlite::ffi::sqlite3_column_count(statement);
    (0..count)
        .map(|index| {
            let name = rusqlite::ffi::sqlite3_column_name(statement, index);
            if name.is_null() {
                String::new()
            } else {
                CStr::from_ptr(name).to_string_lossy().into_owned()
            }
        })
        .collect()
}

/// One column of one SQL result row, in SQLite's own five types.
///
/// Both cursor ops turn this straight into V8 values, so a result row never
/// becomes a JSON string. `serde_json::Value` cannot carry the type faithfully
/// anyway: it holds no byte string, so a BLOB had to travel as a
/// `__celld_bytes` array of decimal numbers, and it holds no infinity, so
/// SQLite's `9e999` collapsed to null.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

unsafe fn sql_cursor_row(statement: *mut rusqlite::ffi::sqlite3_stmt) -> Vec<SqlValue> {
    let count = rusqlite::ffi::sqlite3_column_count(statement);
    (0..count)
        .map(
            |index| match rusqlite::ffi::sqlite3_column_type(statement, index) {
                rusqlite::ffi::SQLITE_INTEGER => {
                    SqlValue::Integer(rusqlite::ffi::sqlite3_column_int64(statement, index))
                }
                rusqlite::ffi::SQLITE_FLOAT => {
                    SqlValue::Real(rusqlite::ffi::sqlite3_column_double(statement, index))
                }
                rusqlite::ffi::SQLITE_TEXT => {
                    let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
                    let pointer = rusqlite::ffi::sqlite3_column_text(statement, index);
                    let bytes = if length == 0 {
                        &[][..]
                    } else {
                        std::slice::from_raw_parts(pointer, length)
                    };
                    SqlValue::Text(sql_text(bytes))
                }
                rusqlite::ffi::SQLITE_BLOB => {
                    let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
                    let pointer: *const u8 =
                        rusqlite::ffi::sqlite3_column_blob(statement, index).cast();
                    let bytes = if length == 0 {
                        Vec::new()
                    } else {
                        std::slice::from_raw_parts(pointer, length).to_vec()
                    };
                    SqlValue::Blob(bytes)
                }
                _ => SqlValue::Null,
            },
        )
        .collect()
}

enum SqlStatementCacheLookup {
    Miss,
    Busy,
    Hit {
        statement: *mut rusqlite::ffi::sqlite3_stmt,
        reused: bool,
        query: Arc<str>,
    },
}

fn take_cached_sql_statement(scope: &str, query: &str) -> SqlStatementCacheLookup {
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let Some(cache) = caches.get_mut(scope) else {
            return SqlStatementCacheLookup::Miss;
        };
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let Some(cache_query) = cache
            .entries
            .get_key_value(query)
            .map(|(query, _)| Arc::clone(query))
        else {
            return SqlStatementCacheLookup::Miss;
        };
        let entry = cache
            .entries
            .get_mut(query)
            .expect("cache key disappeared during lookup");
        entry.last_used = clock;
        if entry.statement.is_null() {
            return SqlStatementCacheLookup::Busy;
        }
        let statement = std::mem::replace(&mut entry.statement, std::ptr::null_mut());
        let reused = entry.use_count > 0;
        entry.use_count = entry.use_count.saturating_add(1);
        SqlStatementCacheLookup::Hit {
            statement,
            reused,
            query: cache_query,
        }
    })
}

/// The memory one cache slot holds: the retained SQL text plus the compiled
/// program that SQLite keeps alive with the statement. The text alone is a bad
/// proxy, because a short query over a wide table compiles to tens of KiB, so
/// a text-length budget admits thousands of statements and bounds nothing.
fn cached_sql_statement_size(query: &str, statement: *mut rusqlite::ffi::sqlite3_stmt) -> usize {
    // SAFETY: the caller holds a live statement, and a status read does not
    // take ownership of it.
    let used = unsafe {
        rusqlite::ffi::sqlite3_stmt_status(statement, rusqlite::ffi::SQLITE_STMTSTATUS_MEMUSED, 0)
    };
    query.len().saturating_add(used.max(0) as usize)
}

/// Drop least-recently-used slots until the cell's cache fits its budget, then
/// remove the cache when it holds nothing. A dropped slot finalizes the
/// statement it holds, and a later use of that query compiles it again.
/// `discard_cached_sql_statement()` removes an empty cache too, so the two
/// paths that can empty a cache leave the same state behind.
fn evict_cached_sql_statements(caches: &mut HashMap<String, SqlStatementCache>, scope: &str) {
    let Some(cache) = caches.get_mut(scope) else {
        return;
    };
    while cache.total_size > SQL_STATEMENT_CACHE_MAX_SIZE {
        let Some(lru) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(query, _)| Arc::clone(query))
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&lru) {
            cache.total_size = cache.total_size.saturating_sub(removed.size);
        }
    }
    if cache.entries.is_empty() {
        caches.remove(scope);
    }
}

fn register_cached_sql_statement(
    scope: &str,
    query: &str,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
) -> Option<Arc<str>> {
    let size = cached_sql_statement_size(query, statement);
    if size > SQL_STATEMENT_CACHE_MAX_SIZE {
        // A slot above the whole budget can never share the cache. It is the
        // most recently used slot, so eviction would drop every other slot
        // before it drops itself, and the next execution would repeat that.
        // One such query therefore empties the cache of a cell on every call.
        // The statement stays a one-off instead.
        return None;
    }
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let cache = caches.entry(scope.to_string()).or_default();
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let cache_query: Arc<str> = Arc::from(query);
        cache.total_size = cache.total_size.saturating_add(size);
        // Install the slot and settle its charge together. A replaced slot that
        // keeps its charge raises `total_size` above what the cache holds, and
        // the cache then evicts live slots to pay a debt that does not exist.
        if let Some(replaced) = cache.entries.insert(
            Arc::clone(&cache_query),
            CachedSqlStatement {
                statement: std::ptr::null_mut(),
                use_count: 1,
                size,
                last_used: clock,
            },
        ) {
            cache.total_size = cache.total_size.saturating_sub(replaced.size);
        }

        evict_cached_sql_statements(&mut caches, scope);
        caches
            .get(scope)
            .is_some_and(|cache| cache.entries.contains_key(query))
            .then_some(cache_query)
    })
}

fn discard_cached_sql_statement(scope: &str, query: &str) {
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let Some(cache) = caches.get_mut(scope) else {
            return;
        };
        if let Some(removed) = cache.entries.remove(query) {
            cache.total_size = cache.total_size.saturating_sub(removed.size);
        }
        if cache.entries.is_empty() {
            caches.remove(scope);
        }
    });
}

fn recycle_sql_statement(scope: &str, query: &str, statement: *mut rusqlite::ffi::sqlite3_stmt) {
    // SAFETY: the caller transfers exclusive ownership of a live statement.
    let reusable = unsafe {
        rusqlite::ffi::sqlite3_reset(statement) == rusqlite::ffi::SQLITE_OK
            && rusqlite::ffi::sqlite3_clear_bindings(statement) == rusqlite::ffi::SQLITE_OK
    };
    let mut retained = false;
    if reusable {
        sql_statement_caches(|caches| {
            let mut caches = caches.borrow_mut();
            let Some(cache) = caches.get_mut(scope) else {
                return;
            };
            let Some(entry) = cache.entries.get_mut(query) else {
                return;
            };
            if !entry.statement.is_null() {
                return;
            }
            // Registration charged the program as SQLite compiled it. A step
            // can grow the program, so measure the slot here, where the reset
            // above has released the memory of the run and the size is final.
            let size = cached_sql_statement_size(query, statement);
            if size > SQL_STATEMENT_CACHE_MAX_SIZE {
                // The slot alone exceeds the budget, so keeping it would empty
                // the cache on every call, as register_cached_sql_statement()
                // explains. Drop the slot and let the caller finalize. The
                // stale charge of the slot goes with it, and a left-behind slot
                // would also report every later use of this query as busy.
                if let Some(removed) = cache.entries.remove(query) {
                    cache.total_size = cache.total_size.saturating_sub(removed.size);
                }
                if cache.entries.is_empty() {
                    caches.remove(scope);
                }
                return;
            }
            entry.statement = statement;
            let previous = std::mem::replace(&mut entry.size, size);
            // The slot owns the statement now, and CachedSqlStatement::drop
            // finalizes it. `retained` therefore means the cache took the
            // statement, and not that this slot survives the eviction below.
            retained = true;
            cache.total_size = cache
                .total_size
                .saturating_sub(previous)
                .saturating_add(size);
            evict_cached_sql_statements(&mut caches, scope);
        });
    }
    if !retained {
        if !reusable {
            discard_cached_sql_statement(scope, query);
        }
        // SAFETY: no cache slot retained the transferred statement.
        unsafe {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
    }
}

fn close_sql_statement_cache(scope: &str) {
    sql_statement_caches(|caches| {
        caches.borrow_mut().remove(scope);
    });
}

fn discard_in_use_sql_statement(
    scope: &str,
    cache_query: Option<&str>,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
) {
    if let Some(query) = cache_query {
        discard_cached_sql_statement(scope, query);
    }
    if !statement.is_null() {
        // SAFETY: the caller transfers exclusive ownership of the statement.
        unsafe {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
    }
}

/// (cursor id, column names, first row, rows written, reused-cached-query)
/// from starting a SQL cursor.
type SqlCursorStart = (u64, Vec<String>, Option<Vec<SqlValue>>, u64, bool);

/// Prepare and step a SQL statement once. The returned cursor owns the native
/// statement and yields at most one copied row per subsequent call.
pub fn sql_cursor_start(
    scope: &str,
    query: &str,
    binds: &[serde_json::Value],
) -> Result<SqlCursorStart, String> {
    let binds: Vec<rusqlite::types::Value> = binds.iter().map(json_to_sql).collect();
    sql_cursor_start_values(scope, query, &binds)
}

/// The typed cursor entry point used after the V8 op validates and installs
/// its out-of-band BLOB values. Keeping the JSON adapter above preserves the
/// existing internal caller contract without sending the hot BLOB path back
/// through JSON.
pub(crate) fn sql_cursor_start_values(
    scope: &str,
    query: &str,
    binds: &[rusqlite::types::Value],
) -> Result<SqlCursorStart, String> {
    require_sql_healthy(scope)?;
    let (cached_statement, cached_query, cache_busy, reused_cached_query) =
        match take_cached_sql_statement(scope, query) {
            SqlStatementCacheLookup::Miss => (std::ptr::null_mut(), None, false, false),
            SqlStatementCacheLookup::Busy => (std::ptr::null_mut(), None, true, false),
            SqlStatementCacheLookup::Hit {
                statement,
                reused,
                query,
            } => (statement, Some(query), false, reused),
        };
    let sql = CString::new(query).map_err(|error| error.to_string())?;
    let result = with(scope, |connection| -> anyhow::Result<_> {
        // `storage.sql.exec` reaches SQLite here, so this is where the `_cf_`
        // reservation has to hold -- the statement is prepared inside, and
        // preparation is when SQLite consults the authorizer.
        as_user_sql(|| {
            // SAFETY: the connection remains in DBS until close(), which drops all
            // SQL cursors first. SQLite receives transient copies of every bind.
            unsafe {
                let database = connection.handle();
                let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
                let changes_before = total_changes_for_handle(database);
                let start = sql.as_ptr();
                let mut source = start;
                let mut saw_prefix = false;
                loop {
                    let using_cached = source == start && !cached_statement.is_null();
                    let mut cache_query = using_cached
                        .then(|| cached_query.as_ref().expect("cached query key").clone());
                    let mut statement = if using_cached {
                        cached_statement
                    } else {
                        std::ptr::null_mut()
                    };
                    let mut tail = std::ptr::null();
                    if !using_cached {
                        let prepare = rusqlite::ffi::sqlite3_prepare_v2(
                            database,
                            source,
                            -1,
                            &mut statement,
                            &mut tail,
                        );
                        if prepare != rusqlite::ffi::SQLITE_OK {
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            return Err(sqlite_operation_failure(
                                scope,
                                database,
                                started_in_transaction,
                                prepare,
                                "prepare SQL cursor",
                            ));
                        }
                    }
                    if statement.is_null() {
                        return Err(anyhow::anyhow!("SQL code did not contain a statement"));
                    }

                    let has_more = !using_cached
                        && !tail.is_null()
                        && CStr::from_ptr(tail)
                            .to_bytes()
                            .iter()
                            .any(|byte| !byte.is_ascii_whitespace());
                    if has_more {
                        if rusqlite::ffi::sqlite3_bind_parameter_count(statement) != 0 {
                            discard_in_use_sql_statement(scope, None, statement);
                            return Err(anyhow::anyhow!(
                                "Wrong number of parameter bindings for SQL query."
                            ));
                        }
                        let limited = statement_limit::start(statement);
                        loop {
                            let step = crate::lock_wait::step(statement);
                            match step {
                                rusqlite::ffi::SQLITE_ROW => {}
                                rusqlite::ffi::SQLITE_DONE => break,
                                _ => {
                                    let error = sqlite_operation_failure(
                                        scope,
                                        database,
                                        started_in_transaction,
                                        step,
                                        "step SQL prefix",
                                    );
                                    discard_in_use_sql_statement(scope, None, statement);
                                    return Err(error);
                                }
                            }
                        }
                        drop(limited);
                        rusqlite::ffi::sqlite3_finalize(statement);
                        source = tail;
                        saw_prefix = true;
                        continue;
                    }

                    let expected = rusqlite::ffi::sqlite3_bind_parameter_count(statement) as usize;
                    if expected != binds.len() {
                        discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                        return Err(anyhow::anyhow!(
                            "Wrong number of parameter bindings for SQL query."
                        ));
                    }
                    for (offset, value) in binds.iter().enumerate() {
                        if bind_cursor_value(statement, offset as i32 + 1, value).is_err() {
                            let error = sqlite_failure(database, "bind sync KV cursor");
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            return Err(error);
                        }
                    }
                    if cache_query.is_none() && !cache_busy && !saw_prefix {
                        cache_query = register_cached_sql_statement(scope, query, statement);
                    }
                    let limited = statement_limit::start(statement);
                    let step = crate::lock_wait::step(statement);
                    drop(limited);
                    return match step {
                        rusqlite::ffi::SQLITE_ROW => {
                            // Read metadata after the first step so SQLite has
                            // automatically recompiled an expired cached statement.
                            let columns = sql_cursor_columns(statement);
                            let row = sql_cursor_row(statement);
                            Ok((
                                database,
                                statement,
                                changes_before,
                                columns,
                                Some(row),
                                0,
                                cache_query,
                            ))
                        }
                        rusqlite::ffi::SQLITE_DONE => {
                            let columns = sql_cursor_columns(statement);
                            let rows_written =
                                total_changes_for_handle(database).saturating_sub(changes_before);
                            Ok((
                                database,
                                statement,
                                changes_before,
                                columns,
                                None,
                                rows_written,
                                cache_query,
                            ))
                        }
                        _ => {
                            let error = sqlite_operation_failure(
                                scope,
                                database,
                                started_in_transaction,
                                step,
                                "step SQL cursor",
                            );
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            Err(error)
                        }
                    };
                }
            }
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
    .map_err(|error| error.to_string())?;

    let (database, statement, changes_before, columns, row, rows_written, cache_query) = result;
    if row.is_none() {
        if let Some(query) = cache_query.as_deref() {
            recycle_sql_statement(scope, query, statement);
        } else {
            discard_in_use_sql_statement(scope, None, statement);
        }
        return Ok((0, columns, row, rows_written, reused_cached_query));
    }
    let id = NEXT_SQL_CURSOR.fetch_add(1, Ordering::Relaxed);
    sql_cursors(|cursors| {
        cursors.borrow_mut().insert(
            id,
            SqlCursor {
                scope: scope.to_string(),
                database,
                statement,
                changes_before,
                cache_query,
            },
        );
    });
    Ok((id, columns, row, rows_written, reused_cached_query))
}

/// Step one row. `Some(row)` is a row and carries no write count, because a
/// cursor's `rowsWritten` is only final once SQLite reports DONE; `None`
/// carries that final count. The two are returned together so a caller cannot
/// read a mid-cursor write count that SQLite has not finished producing.
pub fn sql_cursor_next(cursor_id: u64) -> Result<(Option<Vec<SqlValue>>, u64), String> {
    sql_cursors(|cursors| {
        let mut cursors = cursors.borrow_mut();
        let cursor = cursors
            .get_mut(&cursor_id)
            .ok_or_else(|| "SQL cursor is no longer active".to_string())?;
        if let Some(error) = sql_critical_error(&cursor.scope) {
            cursors.remove(&cursor_id);
            return Err(error);
        }
        // SAFETY: the cursor owns its statement on a connection that remains
        // live until the cursor is removed.
        let started_in_transaction =
            unsafe { rusqlite::ffi::sqlite3_get_autocommit(cursor.database) == 0 };
        let limited = statement_limit::start(cursor.statement);
        let step = unsafe { crate::lock_wait::step(cursor.statement) };
        drop(limited);
        match step {
            rusqlite::ffi::SQLITE_ROW => Ok((Some(unsafe { sql_cursor_row(cursor.statement) }), 0)),
            rusqlite::ffi::SQLITE_DONE => {
                let rows_written = unsafe {
                    total_changes_for_handle(cursor.database).saturating_sub(cursor.changes_before)
                };
                cursors.remove(&cursor_id);
                Ok((None, rows_written))
            }
            _ => {
                let error = sqlite_operation_failure(
                    &cursor.scope,
                    cursor.database,
                    started_in_transaction,
                    step,
                    "step SQL cursor",
                )
                .to_string();
                if let Some(query) = cursor.cache_query.take() {
                    discard_cached_sql_statement(&cursor.scope, &query);
                }
                cursors.remove(&cursor_id);
                Err(error)
            }
        }
    })
}

pub fn sql_cursor_close(cursor_id: u64) {
    sql_cursors(|cursors| {
        cursors.borrow_mut().remove(&cursor_id);
    });
}

/// `(last_insert_rowid, changes)` for the cell's connection. D1 reports both in
/// a statement's `meta`; the DO `SqlStorage` surface exposes neither, so this
/// is a separate read rather than a new field on the cursor result.
pub fn sql_write_meta(scope: &str) -> Result<(i64, u64), String> {
    require_sql_healthy(scope)?;
    with(scope, |connection| {
        Ok((connection.last_insert_rowid(), connection.changes()))
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")))
}

pub fn sql_database_size(scope: &str) -> Result<u64, String> {
    require_sql_healthy(scope)?;
    with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            connection
                .query_row(
                    "SELECT (page_count - freelist_count) * page_size \
                     FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()",
                    [],
                    |row| row.get::<_, u64>(0),
                )
                .map_err(|error| error.to_string())
        })
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")))
}

// ---- D1 -------------------------------------------------------------------
// The D1 binding's one execution primitive. The first version of the binding
// was assembled out of the DO `SqlStorage` ops -- cursor start, cursor next, a
// separate `sql_write_meta` read, a JS remainder parser -- and each seam
// between them carried a contract nothing enforced: the meta read was only
// correct if no other statement ran on the connection in between, blob binds
// rode a sentinel object that anything else silently turned into NULL, and JS
// re-derived "is this SQL complete" beside SQLite's own answer. `d1_run` is
// the replacement: one typed request in, one typed result out, rows and the
// metadata snapshot taken from the same execution on the same connection, and
// SQLite alone deciding what is and is not a statement.

/// Rows one D1 result set can carry across the binding. In-cell iteration
/// streams; a `.all()` from a Worker materializes the whole result set and
/// structured-clones it into the calling isolate. The bound exists so that
/// "the query was too large" and "the isolate died" are different messages.
pub const D1_MAX_ROWS: usize = 100_000;

/// Bytes one D1 result set can carry across the binding. The result exists in
/// two heaps at once -- materialized in the database cell's isolate, then
/// cloned into the caller's -- and the default isolate heap is 128 MiB, so
/// 32 MiB keeps both copies inside it with room for the application's own
/// state. The row cap bounds ordinary rows; this bounds wide ones, which
/// 100,000 rows of TEXT or BLOB would otherwise not.
pub const D1_MAX_RESULT_BYTES: usize = 32 * 1024 * 1024;

/// What the answer of a batch can carry: its rows, which count here as for
/// [`D1_MAX_RESULT_BYTES`], and the column names and `meta` of each statement. The meta of
/// an INSERT has about 220 bytes, so this ends at some 300,000 of them.
pub const D1_MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// One D1 request. The modes are explicit because their contracts differ:
/// a prepared statement is exactly one statement with binds, an exec is many
/// statements with none, and a migration is an exec plus its bookkeeping row
/// inside one transaction. The first adapter multiplexed all three through
/// the general SQL ops, and the differences lived as conventions in JS.
#[derive(serde::Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum D1Request {
    /// `prepare(sql)` with positional binds: one statement, no more.
    Prepared {
        sql: String,
        #[serde(default)]
        params: Vec<serde_json::Value>,
        /// `first()` keeps one row on this side of the boundary, so a first()
        /// over a large table neither clones the table nor trips a cap.
        #[serde(default)]
        first: bool,
    },
    /// `exec(sql)`: multi-statement, SQLite decides where statements end.
    Exec {
        sql: String,
        /// The Worker binding's `exec()` reports counts only, as upstream
        /// does; `celld d1 execute` asks for the rows too.
        #[serde(default)]
        rows: bool,
    },
    /// One migration file plus its bookkeeping row, in one transaction.
    Migrate {
        name: String,
        sql: String,
        /// The wrangler bookkeeping table, per binding
        /// (`migrations_table`). Joined into SQL as an identifier, so it is
        /// refused unless it is a plain identifier.
        table: String,
    },
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct D1PreparedRequest {
    sql: String,
    #[serde(default)]
    params: Vec<serde_json::Value>,
}

/// D1 `meta`, snapshotted inside the same execution that produced the rows.
/// `last_row_id` and `changes` are connection-level in SQLite, so reading
/// them in a second call was only correct while nothing else ran on the
/// cell's connection in between -- an invariant no code enforced.
///
/// An application sees the fields in this order, which is the alphabet.
#[derive(serde::Serialize)]
pub struct D1Meta {
    changed_db: bool,
    changes: u64,
    duration: f64,
    last_row_id: i64,
    rows_read: u64,
    rows_written: u64,
    served_by: &'static str,
    /// One writer, no replicas: every read is served by the primary, and
    /// saying so honestly beats omitting the field.
    served_by_primary: bool,
    served_by_region: &'static str,
    size_after: u64,
}

/// One result set: positional rows plus the column names to shape them with.
/// Rows stay positional on the wire so `.all()` and `.raw()` share one copy.
#[derive(serde::Serialize)]
pub struct D1Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

#[derive(serde::Serialize)]
pub struct D1PreparedResult {
    columns: Vec<String>,
    rows: Vec<Vec<serde_json::Value>>,
    meta: D1Meta,
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub enum D1Response {
    Prepared(D1PreparedResult),
    /// The JSON of each [`D1PreparedResult`], with a comma between them. As structures and
    /// as a tree of JSON the results of a batch took 2 KB for each statement.
    #[serde(skip)]
    Batch(String),
    Exec {
        count: u64,
        duration: f64,
        results: Vec<D1Rows>,
    },
    Migrate {
        count: u64,
        duration: f64,
    },
}

/// A typed refusal. `family` is the prefix applications match on
/// (`D1_ERROR`, `D1_TYPE_ERROR`, `D1_EXEC_ERROR`), kept apart from the
/// message so the JS client builds the error and its `.cause` without
/// parsing its own wire format.
pub struct D1Failure {
    pub family: &'static str,
    pub message: String,
}

fn d1_error(message: impl Into<String>) -> D1Failure {
    D1Failure {
        family: "D1_ERROR",
        message: message.into(),
    }
}

fn d1_exec_error(message: impl Into<String>) -> D1Failure {
    D1Failure {
        family: "D1_EXEC_ERROR",
        message: message.into(),
    }
}

/// The refusal for SQL whose tail SQLite could not parse into a statement.
/// It is loud on purpose: the statements before the tail have already run,
/// so silence here is how a truncated migration once recorded itself as
/// applied.
const D1_INCOMPLETE: &str =
    "the SQL ends in an incomplete statement, which did not run: terminate \
     the last statement with a semicolon, or close an open quote";

/// Encode one bind value, refusing what it cannot represent. The JS client
/// validates at the public boundary (`bind()` throws `D1_TYPE_ERROR` as
/// upstream does); this is the second lock on the same door, because the CLI
/// route reaches this function without that client. The previous adapter
/// mapped anything unrecognized to SQL NULL, so a `Uint8Array` bind stored
/// NULL and nothing said so.
fn d1_bind_value(
    value: &serde_json::Value,
    blobs: &mut [bytes::Bytes],
) -> Result<rusqlite::types::Value, D1Failure> {
    use rusqlite::types::Value;
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(flag) => Ok(Value::Integer(*flag as i64)),
        serde_json::Value::Number(number) if number.is_i64() => {
            Ok(Value::Integer(number.as_i64().expect("checked i64")))
        }
        serde_json::Value::Number(number) => Ok(Value::Real(number.as_f64().unwrap_or(0.0))),
        serde_json::Value::String(text) => Ok(Value::Text(text.clone())),
        // The bytes are beside the JSON, and this is their place in the list. Each has one
        // statement, and is freed before the next one runs.
        serde_json::Value::Object(object) if object.contains_key(D1_BYTES) => object[D1_BYTES]
            .as_u64()
            .and_then(|place| blobs.get_mut(usize::try_from(place).ok()?))
            .map(|bytes| Value::Blob(std::mem::take(bytes).into()))
            .ok_or_else(|| D1Failure {
                family: "D1_TYPE_ERROR",
                message: "a BLOB bind has no bytes".to_string(),
            }),
        serde_json::Value::Array(items) => {
            // Upstream's wire format for a BLOB bind: an array of bytes. The
            // CLI sends it, and so does a node of an earlier version.
            let mut bytes = Vec::with_capacity(items.len());
            for item in items {
                match item.as_u64().filter(|byte| *byte < 256) {
                    Some(byte) => bytes.push(byte as u8),
                    None => {
                        return Err(D1Failure {
                            family: "D1_TYPE_ERROR",
                            message: format!(
                                "Type 'object' not supported for value '{item}': an array bind \
                                 must hold bytes 0-255"
                            ),
                        })
                    }
                }
            }
            Ok(Value::Blob(bytes))
        }
        other => Err(D1Failure {
            family: "D1_TYPE_ERROR",
            message: format!("Type 'object' not supported for value '{other}'"),
        }),
    }
}

fn d1_json_string_len(value: &str) -> usize {
    value.chars().fold(2usize, |length, character| {
        let escaped = match character {
            '"' | '\\' | '\u{0008}' | '\t' | '\n' | '\u{000c}' | '\r' => 2,
            '\u{0000}'..='\u{001f}' => 6,
            other => other.len_utf8(),
        };
        length.saturating_add(escaped)
    })
}

/// The key of a BLOB on its way between the D1 cell and the engine: base64.
const D1_BYTES: &str = "__celld_base64";

/// The heap that one byte of a BLOB takes in the caller, which gets an array
/// of numbers.
const D1_ARRAY_ELEMENT_BYTES: usize = 8;

/// One result cell as JSON, plus the approximate bytes it will occupy in the
/// caller's heap, for the result-bytes cap. A BLOB is base64 here; the client
/// makes the array of bytes that upstream D1 returns.
unsafe fn d1_row_value(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    index: i32,
    available: usize,
) -> Result<(serde_json::Value, usize), D1RowValueError> {
    let scalar_bytes = std::mem::size_of::<serde_json::Value>();
    match rusqlite::ffi::sqlite3_column_type(statement, index) {
        rusqlite::ffi::SQLITE_INTEGER => {
            if scalar_bytes > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((
                serde_json::json!(rusqlite::ffi::sqlite3_column_int64(statement, index)),
                scalar_bytes,
            ))
        }
        rusqlite::ffi::SQLITE_FLOAT => {
            if scalar_bytes > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((
                serde_json::json!(rusqlite::ffi::sqlite3_column_double(statement, index)),
                scalar_bytes,
            ))
        }
        rusqlite::ffi::SQLITE_TEXT => {
            let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
            let pointer = rusqlite::ffi::sqlite3_column_text(statement, index);
            let bytes = if length == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(pointer, length)
            };
            let value = sql_text(bytes);
            // serde_json escapes quotes, backslashes, and controls when the
            // response crosses into V8. Charge that wire shape now: decoded
            // bytes let NUL-heavy TEXT expand sixfold after the cap passed.
            let expanded = scalar_bytes.saturating_add(d1_json_string_len(&value));
            if expanded > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((serde_json::Value::String(value), expanded))
        }
        rusqlite::ffi::SQLITE_BLOB => {
            let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
            // Charge the array that the caller gets before allocating
            // anything. Raw byte length let a sub-limit BLOB defeat the cap.
            let expanded = length
                .saturating_mul(D1_ARRAY_ELEMENT_BYTES)
                .saturating_add(scalar_bytes);
            if expanded > available {
                return Err(D1RowValueError::ResultLimit);
            }
            let pointer: *const u8 = rusqlite::ffi::sqlite3_column_blob(statement, index).cast();
            let bytes = if length == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(pointer, length)
            };
            let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
            Ok((serde_json::json!({ D1_BYTES: encoded }), expanded))
        }
        _ => {
            if scalar_bytes > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((serde_json::Value::Null, scalar_bytes))
        }
    }
}

enum D1RowValueError {
    ResultLimit,
}

fn d1_result_limit_error(limit: usize) -> String {
    format!(
        "query result exceeds {limit} bytes, which is more than one D1 result set can carry \
         across a binding; narrow the query, or iterate inside a Durable Object where the \
         cursor streams"
    )
}

/// What stepping one statement to completion left behind.
struct D1Stepped {
    rows: Vec<Vec<serde_json::Value>>,
    rows_read: u64,
    /// The result refusal, when one fired. The statement still ran to
    /// completion because its effects happen as its steps do. Stopping an
    /// `INSERT ... RETURNING` at a bad result would silently lose the writes
    /// that the remaining steps carry. Drain first, then refuse the result.
    over: Option<String>,
}

/// Step a prepared statement to completion, keeping at most `keep` rows and
/// charging kept bytes against `budget`. The caller finalizes the statement
/// on every path. `keep` below the row cap means the caller asked for fewer
/// rows (`first()` keeps one), so rows past it are dropped without an error;
/// at the cap, overflow is a refusal.
unsafe fn d1_step_to_done(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    started_in_transaction: bool,
    keep: usize,
    budget: &mut usize,
) -> Result<D1Stepped, String> {
    let column_count = rusqlite::ffi::sqlite3_column_count(statement);
    let mut stepped = D1Stepped {
        rows: Vec::new(),
        rows_read: 0,
        over: None,
    };
    let limited = statement_limit::start(statement);
    loop {
        match crate::lock_wait::step(statement) {
            rusqlite::ffi::SQLITE_ROW => {
                stepped.rows_read += 1;
                if stepped.over.is_some() || keep == 0 {
                    continue;
                }
                if stepped.rows.len() >= keep {
                    if keep >= D1_MAX_ROWS {
                        stepped.over = Some(format!(
                            "query returned more than {D1_MAX_ROWS} rows, which is more than \
                             one D1 result set can carry across a binding; narrow the query, \
                             or iterate inside a Durable Object where the cursor streams"
                        ));
                    }
                    continue;
                }
                let mut row = Vec::with_capacity(column_count as usize);
                let mut row_bytes = 0usize;
                let mut row_over = false;
                for index in 0..column_count {
                    let available = budget.saturating_sub(row_bytes);
                    let (value, size) = match d1_row_value(statement, index, available) {
                        Ok(value) => value,
                        Err(D1RowValueError::ResultLimit) => {
                            row_over = true;
                            break;
                        }
                    };
                    row_bytes += size;
                    row.push(value);
                }
                if row_over {
                    if stepped.over.is_none() {
                        stepped.over = Some(d1_result_limit_error(D1_MAX_RESULT_BYTES));
                    }
                    continue;
                }
                let Some(remaining) = budget.checked_sub(row_bytes) else {
                    stepped.over = Some(d1_result_limit_error(D1_MAX_RESULT_BYTES));
                    continue;
                };
                *budget = remaining;
                stepped.rows.push(row);
            }
            rusqlite::ffi::SQLITE_DONE => return Ok(stepped),
            code => {
                drop(limited);
                return Err(d1_sqlite_failure(
                    scope,
                    database,
                    started_in_transaction,
                    code,
                ));
            }
        }
    }
}

unsafe fn d1_rows_read(statement: *mut rusqlite::ffi::sqlite3_stmt, emitted: u64) -> u64 {
    let full_scan_steps = rusqlite::ffi::sqlite3_stmt_status(
        statement,
        rusqlite::ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP,
        0,
    ) as u64;
    let scanned = full_scan_steps.saturating_add(u64::from(full_scan_steps > 0));
    emitted.max(scanned)
}

/// The schema cookie, which moves on every DDL statement. `total_changes`
/// cannot see DDL — a CREATE TABLE writes no counted row — so `changed_db`
/// compares this across the statement instead of trusting
/// `sqlite3_stmt_readonly` alone, which reported `changed_db: true` for
/// `UPDATE ... WHERE 0` where upstream reports the false its name promises.
fn d1_schema_version(connection: &mut Connection) -> i64 {
    without_sql_authorizer(connection, |connection| {
        connection
            .query_row("PRAGMA schema_version", [], |row| row.get(0))
            .unwrap_or(0)
    })
}

/// SQLite's own message for a failed D1 operation, with the poison
/// classification the other storage ops apply. The message carries no
/// operation prefix, because applications match on it -- upstream reports
/// `D1_ERROR: no such table: x`, not the name of the internal step that
/// noticed.
fn d1_sqlite_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
) -> String {
    let limit = statement_limit::failure(result_code);
    // The limit ended a statement of a batch, whose transaction is not the
    // application's. The caller rolls it back and says that the batch failed,
    // so the database need not start again.
    let started_in_transaction = started_in_transaction && limit.is_none();
    let _ = sqlite_operation_failure(scope, database, started_in_transaction, result_code, "d1");
    if let Some(limit) = limit {
        return limit;
    }
    // SAFETY: database is the live handle owned by the scope's Connection.
    unsafe {
        CStr::from_ptr(rusqlite::ffi::sqlite3_errmsg(database))
            .to_string_lossy()
            .into_owned()
    }
}

/// Whether `tail` holds another statement. Trivia -- whitespace and comments,
/// terminated or not -- prepares to a null statement, so SQLite's tokenizer
/// answers this rather than a re-implementation of it in JS.
unsafe fn d1_tail_has_statement(
    database: *mut rusqlite::ffi::sqlite3,
    tail: *const std::ffi::c_char,
) -> bool {
    if tail.is_null() {
        return false;
    }
    let mut statement = std::ptr::null_mut();
    let prepare =
        rusqlite::ffi::sqlite3_prepare_v2(database, tail, -1, &mut statement, std::ptr::null_mut());
    if !statement.is_null() {
        rusqlite::ffi::sqlite3_finalize(statement);
        return true;
    }
    // A tail that fails to prepare is not trivia either: it is a statement
    // SQLite refused, and the refusal belongs to the caller's error, not to
    // a silent drop.
    prepare != rusqlite::ffi::SQLITE_OK
}

/// Whether SQLite refused a statement because the text ends inside it: the statement
/// goes on, or a quote is open. An open quote is a token that SQLite does not know, and
/// no closed one is. `sqlite3_complete` cannot tell this. It is false for each text
/// without a last semicolon, whatever the error is.
fn d1_is_cut(error: &str) -> bool {
    let token = error.strip_prefix("unrecognized token: \"");
    error == "incomplete input"
        || token.is_some_and(|token| token.starts_with(['\'', '"', '`', '[']))
}

/// The error of the statement at `sql[from..]`, in the words of D1: "Error in line N:
/// <line>: <error>" (workerd, `exec` in d1-api.ts). Cloudflare runs each line as a
/// statement; here it is the line in which the statement begins. A line of a dump can
/// be megabytes long, so the error has only its first characters.
fn d1_error_in_line(sql: &str, from: usize, error: &str) -> String {
    const SHOWN_CHARS: usize = 300;
    let mut statement = &sql[from..];
    loop {
        let trimmed = statement.trim_start_matches([' ', '\t', '\n', '\r', '\x0c', ';']);
        let comment = if trimmed.starts_with("--") {
            trimmed.find('\n')
        } else {
            let inside = trimmed.strip_prefix("/*");
            inside.and_then(|inside| inside.find("*/").map(|end| end + 4))
        };
        statement = trimmed;
        match comment {
            Some(end) => statement = &trimmed[end..],
            None => break,
        }
    }
    let at = sql.len() - statement.len();
    let first = sql.len() - sql.trim_start().len();
    let number = sql[first.min(at)..at].matches('\n').count() + 1;
    let begin = sql[..at].rfind('\n').map_or(0, |end| end + 1);
    let line = sql[begin..].lines().next().unwrap_or_default().trim();
    let (line, more) = match line.char_indices().nth(SHOWN_CHARS) {
        Some((end, _)) => (&line[..end], "..."),
        None => (line, ""),
    };
    format!("Error in line {number}: {line}{more}: {error}")
}

/// The count and rows of an exec-style run over `source`. On success the
/// whole source ran; the caller owns any surrounding transaction.
unsafe fn d1_run_statements(
    scope: &str,
    connection: &mut Connection,
    source: &CString,
    input: &str,
    keep_rows: bool,
    failure: fn(String) -> D1Failure,
) -> Result<(u64, Vec<D1Rows>), D1Failure> {
    let database = connection.handle();
    let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
    let mut budget = D1_MAX_RESULT_BYTES;
    let mut source_ptr = source.as_ptr();
    let mut count = 0_u64;
    let mut results = Vec::new();
    loop {
        let from = source_ptr.offset_from(source.as_ptr()) as usize;
        let failure = |error: String| failure(d1_error_in_line(input, from, &error));
        let mut statement = std::ptr::null_mut();
        let mut tail = std::ptr::null();
        let prepare =
            rusqlite::ffi::sqlite3_prepare_v2(database, source_ptr, -1, &mut statement, &mut tail);
        if prepare != rusqlite::ffi::SQLITE_OK {
            if !statement.is_null() {
                rusqlite::ffi::sqlite3_finalize(statement);
            }
            // The operator needs to know that the text was cut, not to parse
            // SQLite's guess.
            let error = d1_sqlite_failure(scope, database, started_in_transaction, prepare);
            return Err(failure(if d1_is_cut(&error) {
                D1_INCOMPLETE.to_string()
            } else {
                error
            }));
        }
        if statement.is_null() {
            // Nothing but trivia remains. Unlike `sql_ingest`, nothing here
            // re-checks `sqlite3_complete` on what was consumed: exec input
            // is whole, not a stream, so a final statement without its
            // semicolon is a statement, not a fragment (upstream runs
            // `exec("select 1")`).
            return Ok((count, results));
        }
        let offset = tail.offset_from(source.as_ptr()) as usize;
        if input.get(offset..).is_none() {
            rusqlite::ffi::sqlite3_finalize(statement);
            return Err(failure("SQLite returned an invalid SQL tail".to_string()));
        }
        let columns = sql_cursor_columns(statement);
        let keep = if keep_rows && !columns.is_empty() {
            D1_MAX_ROWS
        } else {
            0
        };
        let stepped = d1_step_to_done(
            scope,
            database,
            statement,
            started_in_transaction,
            keep,
            &mut budget,
        );
        rusqlite::ffi::sqlite3_finalize(statement);
        let stepped = stepped.map_err(failure)?;
        if let Some(over) = stepped.over {
            return Err(failure(over));
        }
        count += 1;
        if keep > 0 {
            results.push(D1Rows {
                columns,
                rows: stepped.rows,
            });
        }
        source_ptr = tail;
    }
}

unsafe fn d1_run_prepared(
    scope: &str,
    connection: &mut Connection,
    sql: &str,
    (params, blobs): (&[serde_json::Value], &mut [bytes::Bytes]),
    keep: usize,
    budget: &mut usize,
    started: std::time::Instant,
) -> Result<D1PreparedResult, D1Failure> {
    let mut binds = Vec::with_capacity(params.len());
    for value in params {
        binds.push(d1_bind_value(value, blobs)?);
    }
    let source =
        CString::new(sql).map_err(|error| d1_error(format!("invalid SQL text: {error}")))?;
    let database = connection.handle();
    let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
    let changes_before = total_changes_for_handle(database);
    let schema_before = d1_schema_version(connection);
    let mut statement = std::ptr::null_mut();
    let mut tail = std::ptr::null();
    let prepare =
        rusqlite::ffi::sqlite3_prepare_v2(database, source.as_ptr(), -1, &mut statement, &mut tail);
    if prepare != rusqlite::ffi::SQLITE_OK {
        if !statement.is_null() {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
        return Err(d1_error(d1_sqlite_failure(
            scope,
            database,
            started_in_transaction,
            prepare,
        )));
    }
    if statement.is_null() {
        return Err(d1_error("No SQL statements detected."));
    }
    if d1_tail_has_statement(database, tail) {
        rusqlite::ffi::sqlite3_finalize(statement);
        return Err(d1_error(
            "A prepared SQL statement must contain only one statement.",
        ));
    }
    let expected = rusqlite::ffi::sqlite3_bind_parameter_count(statement) as usize;
    if expected != binds.len() {
        rusqlite::ffi::sqlite3_finalize(statement);
        return Err(d1_error(
            "Wrong number of parameter bindings for SQL query.",
        ));
    }
    for (offset, value) in binds.iter().enumerate() {
        if let Err(code) = bind_cursor_value(statement, offset as i32 + 1, value) {
            let failure = d1_sqlite_failure(scope, database, started_in_transaction, code);
            rusqlite::ffi::sqlite3_finalize(statement);
            return Err(d1_error(failure));
        }
    }
    let readonly = rusqlite::ffi::sqlite3_stmt_readonly(statement) != 0;
    let columns = sql_cursor_columns(statement);
    let stepped = d1_step_to_done(
        scope,
        database,
        statement,
        started_in_transaction,
        keep,
        budget,
    );
    let rows_read = stepped
        .as_ref()
        .ok()
        .map(|stepped| d1_rows_read(statement, stepped.rows_read));
    rusqlite::ffi::sqlite3_finalize(statement);
    let stepped = stepped.map_err(d1_error)?;
    if let Some(over) = stepped.over {
        return Err(d1_error(over));
    }
    let rows_written = total_changes_for_handle(database).saturating_sub(changes_before);
    let last_row_id = if readonly {
        0
    } else {
        connection.last_insert_rowid()
    };
    let changed_db =
        !readonly && (rows_written > 0 || d1_schema_version(connection) != schema_before);
    Ok(D1PreparedResult {
        columns,
        rows: stepped.rows,
        meta: D1Meta {
            duration: started.elapsed().as_secs_f64() * 1000.0,
            rows_read: rows_read.unwrap_or(stepped.rows_read),
            rows_written,
            last_row_id,
            // Not `sqlite3_changes`: that keeps the number of an earlier write when
            // this statement wrote no row, and leaves out its triggers.
            changes: rows_written,
            changed_db,
            size_after: d1_database_size(connection),
            served_by: "celld",
            served_by_region: "local",
            served_by_primary: true,
        },
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum D1TransactionOperation {
    Begin,
    Commit,
    Rollback,
}

impl D1TransactionOperation {
    fn sql(self) -> &'static str {
        match self {
            Self::Begin => "BEGIN IMMEDIATE",
            Self::Commit => "COMMIT",
            Self::Rollback => "ROLLBACK",
        }
    }
}

fn d1_poison_transaction(scope: &str, error: String) {
    latch_critical_error(scope, &error);
}

fn d1_rollback_after_commit_failure(
    scope: &str,
    connection: &mut Connection,
) -> Result<(), String> {
    #[cfg(celld_internal_tests)]
    if let Some(result_code) = D1_ROLLBACK_FAULT.with(std::cell::Cell::take) {
        // SAFETY: the handle belongs to this live connection.
        let database = unsafe { connection.handle() };
        return Err(d1_critical_transaction_failure(
            scope,
            database,
            result_code,
        ));
    }
    without_sql_authorizer(connection, |connection| {
        connection.execute_batch("ROLLBACK")
    })
    .map_err(|error| {
        if let rusqlite::Error::SqliteFailure(sqlite, _) = &error {
            // SAFETY: the handle belongs to this live connection.
            let database = unsafe { connection.handle() };
            d1_critical_transaction_failure(scope, database, sqlite.extended_code)
        } else {
            error.to_string()
        }
    })
}

fn d1_transaction_control(
    scope: &str,
    connection: &mut Connection,
    operation: D1TransactionOperation,
    failure: fn(String) -> D1Failure,
) -> Result<(), D1Failure> {
    #[cfg(celld_internal_tests)]
    let injected = if operation == D1TransactionOperation::Commit {
        D1_COMMIT_FAULT.with(std::cell::Cell::take)
    } else {
        None
    };
    #[cfg(not(celld_internal_tests))]
    let injected: Option<i32> = None;

    let result = if let Some(result_code) = injected {
        Err((result_code, None))
    } else {
        without_sql_authorizer(connection, |connection| {
            connection.execute_batch(operation.sql())
        })
        .map_err(|error| {
            let code = match &error {
                rusqlite::Error::SqliteFailure(sqlite, _) => Some(sqlite.extended_code),
                _ => None,
            };
            (code.unwrap_or(rusqlite::ffi::SQLITE_ERROR), Some(error))
        })
    };

    result.map_err(|(result_code, error)| {
        let message = match error {
            Some(error) if operation == D1TransactionOperation::Begin => error.to_string(),
            Some(error) if !matches!(error, rusqlite::Error::SqliteFailure(_, _)) => {
                error.to_string()
            }
            _ => {
                // SAFETY: the handle belongs to this live connection. A failed
                // COMMIT or ROLLBACK can leave transaction state uncertain.
                let database = unsafe { connection.handle() };
                d1_critical_transaction_failure(scope, database, result_code)
            }
        };

        if operation == D1TransactionOperation::Commit && !connection.is_autocommit() {
            if let Err(rollback) = d1_rollback_after_commit_failure(scope, connection) {
                d1_poison_transaction(
                    scope,
                    format!("failed to roll back after COMMIT failure: {rollback}"),
                );
            }
        }

        failure(message)
    })
}

fn d1_critical_transaction_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    result_code: i32,
) -> String {
    let error =
        sqlite_operation_failure(scope, database, true, result_code, "control D1 transaction")
            .to_string();
    let primary = result_code & 0xff;
    if matches!(
        primary,
        rusqlite::ffi::SQLITE_FULL
            | rusqlite::ffi::SQLITE_IOERR
            | rusqlite::ffi::SQLITE_NOMEM
            | rusqlite::ffi::SQLITE_INTERRUPT
    ) {
        // A D1 call owns its transaction bracket and cannot hand an open or
        // ambiguous one back to application code. Fail closed even when
        // SQLite did not re-enable autocommit after the control failure.
        latch_critical_error(scope, &error);
    }
    error
}

#[cfg(celld_internal_tests)]
thread_local! {
    static D1_COMMIT_FAULT: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
    static D1_ROLLBACK_FAULT: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

#[cfg(celld_internal_tests)]
pub fn set_d1_commit_fault_for_test(result_code: i32) {
    D1_COMMIT_FAULT.with(|fault| fault.set(Some(result_code)));
}

#[cfg(celld_internal_tests)]
pub fn set_d1_rollback_fault_for_test(result_code: i32) {
    D1_ROLLBACK_FAULT.with(|fault| fault.set(Some(result_code)));
}

/// What the connection has for each of [`SQL_SETTINGS`], in their order.
fn sql_settings(connection: &Connection) -> rusqlite::Result<[bool; SQL_SETTINGS.len()]> {
    let mut settings = [false; SQL_SETTINGS.len()];
    for (name, setting) in SQL_SETTINGS.iter().zip(&mut settings) {
        *setting = match *name {
            // SQLite tells the value of this one only by what LIKE does.
            "case_sensitive_like" => {
                connection.query_row("SELECT 'a' NOT LIKE 'A'", [], |row| row.get(0))?
            }
            name => connection.pragma_query_value(None, name, |row| row.get(0))?,
        };
    }
    Ok(settings)
}

/// Whether SQL can hold a PRAGMA. There is no other way to write the word, and one that is
/// only text or a name costs no more than reading the settings.
fn names_a_pragma(sql: &str) -> bool {
    let mut words = sql.as_bytes().windows(6);
    words.any(|word| word.eq_ignore_ascii_case(b"pragma"))
}

type SqlSettings = [bool; SQL_SETTINGS.len()];

fn settings_before(connection: &mut Connection) -> Result<SqlSettings, D1Failure> {
    without_sql_authorizer(connection, |connection| sql_settings(connection))
        .map_err(|error| d1_error(format!("read the settings of the connection: {error}")))
}

/// Put back what a request has set.
fn put_back_settings(scope: &str, before: &SqlSettings) {
    let put_back = with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            let after = sql_settings(connection)?;
            for (name, (before, after)) in SQL_SETTINGS.iter().zip(before.iter().zip(after)) {
                if *before != after {
                    connection.pragma_update(None, name, before)?;
                }
            }
            Ok::<_, rusqlite::Error>(())
        })
    });
    if let Some(Err(error)) = put_back {
        // The next request must not run with them. The database starts again instead.
        let error = format!("put back what a PRAGMA of D1 had set: {error}");
        latch_critical_error(scope, &error);
    }
}

/// Whether the application may run a request now.
fn d1_is_open(scope: &str) -> Result<(), D1Failure> {
    require_sql_healthy(scope).map_err(d1_error)?;
    match crate::data_api::import::closed_to_application(scope) {
        Some(closed) => Err(d1_error(closed)),
        None => Ok(()),
    }
}

/// `batch(statements)`: prepared statements in one transaction. Each is parsed when its
/// turn comes. As a list of structures they took 1.9 KB each, and a batch can have 100,000.
fn d1_run_batch(
    scope: &str,
    statements: &[&serde_json::value::RawValue],
    blobs: &mut [bytes::Bytes],
) -> Result<D1Response, D1Failure> {
    d1_is_open(scope)?;
    // Read before the first statement that can change them.
    let mut before = None;
    let response = with_mut(scope, |connection| {
        if !connection.is_autocommit() {
            return Err(d1_error("batch cannot start inside an open transaction"));
        }
        d1_transaction_control(scope, connection, D1TransactionOperation::Begin, d1_error)?;
        let ran = as_user_sql(|| {
            let mut results = String::new();
            let mut budget = D1_MAX_RESULT_BYTES;
            let mut described = 0;
            for statement in statements {
                let statement_started = std::time::Instant::now();
                let statement: D1PreparedRequest = serde_json::from_str(statement.get())
                    .map_err(|error| d1_error(format!("invalid D1 request: {error}")))?;
                if before.is_none() && names_a_pragma(&statement.sql) {
                    before = Some(settings_before(connection)?);
                }
                // SAFETY: as for the prepared mode above. Every statement
                // uses this connection inside the same transaction.
                let result = unsafe {
                    d1_run_prepared(
                        scope,
                        connection,
                        &statement.sql,
                        (&statement.params, blobs),
                        D1_MAX_ROWS,
                        &mut budget,
                        statement_started,
                    )
                }?;
                let begin = results.len();
                if begin > 0 {
                    results.push(',');
                }
                results += "{\"columns\":";
                results += &d1_text(&result.columns);
                results += ",\"meta\":";
                results += &d1_text(&result.meta);
                results += ",\"rows\":";
                described += results.len() - begin;
                if described + (D1_MAX_RESULT_BYTES - budget) > D1_MAX_BATCH_BYTES {
                    return Err(d1_error(d1_result_limit_error(D1_MAX_BATCH_BYTES)));
                }
                results += &d1_text(&result.rows);
                results.push('}');
            }
            Ok(results)
        });
        match ran {
            Ok(results) => {
                d1_transaction_control(
                    scope,
                    connection,
                    D1TransactionOperation::Commit,
                    d1_error,
                )?;
                Ok(D1Response::Batch(results))
            }
            Err(failure) => {
                if !connection.is_autocommit() {
                    let _ = d1_transaction_control(
                        scope,
                        connection,
                        D1TransactionOperation::Rollback,
                        d1_error,
                    );
                }
                Err(failure)
            }
        }
    })
    .unwrap_or_else(|| Err(d1_error(format!("no db for {scope}"))));
    if let Some(before) = before {
        put_back_settings(scope, &before);
    }
    response
}

/// Run one D1 request against a cell's SQLite: the binding's single seam
/// into the engine.
///
/// All requests share one connection, and a PRAGMA of D1 applies to its own transaction
/// only (developers.cloudflare.com/d1/sql-api/sql-statements/). So what the request sets
/// is put back here, where each one ends, also one that failed: SQLite sets most of them
/// while it prepares the statement. `foreign_keys` then never changes anything, as on
/// Cloudflare: SQLite ignores it inside a transaction, and a statement alone has nothing
/// after it. [`d1_run_batch`] does the same.
pub fn d1_run(
    scope: &str,
    request: &D1Request,
    blobs: &mut [bytes::Bytes],
) -> Result<D1Response, D1Failure> {
    let (D1Request::Prepared { sql, .. }
    | D1Request::Exec { sql, .. }
    | D1Request::Migrate { sql, .. }) = request;
    if !names_a_pragma(sql) {
        return d1_run_request(scope, request, blobs);
    }
    require_sql_healthy(scope).map_err(d1_error)?;
    let before = with_mut(scope, settings_before);
    let before = before.unwrap_or_else(|| Err(d1_error(format!("no db for {scope}"))))?;
    let response = d1_run_request(scope, request, blobs);
    put_back_settings(scope, &before);
    response
}

/// Everything a statement's `meta` needs is read here, inside the same execution, on the
/// same connection.
fn d1_run_request(
    scope: &str,
    request: &D1Request,
    blobs: &mut [bytes::Bytes],
) -> Result<D1Response, D1Failure> {
    d1_is_open(scope)?;
    let started = std::time::Instant::now();
    match request {
        D1Request::Prepared { sql, params, first } => {
            let keep = if *first { 1 } else { D1_MAX_ROWS };
            with_mut(scope, |connection| {
                as_user_sql(|| {
                    let mut budget = D1_MAX_RESULT_BYTES;
                    // SAFETY: the connection lives in DBS until close(), and
                    // the helper finalizes its statement on every path.
                    unsafe {
                        let params = (&params[..], blobs);
                        d1_run_prepared(scope, connection, sql, params, keep, &mut budget, started)
                    }
                    .map(D1Response::Prepared)
                })
            })
            .unwrap_or_else(|| Err(d1_error(format!("no db for {scope}"))))
        }
        D1Request::Exec { sql, rows } => {
            let source = CString::new(sql.as_str())
                .map_err(|error| d1_exec_error(format!("invalid SQL text: {error}")))?;
            with_mut(scope, |connection| {
                // One transaction per exec, as upstream D1 runs it (verified
                // against workerd's D1 under miniflare: a failing line rolls
                // the whole call back). Without the bracket the statements
                // before a failure land, so "the exec failed" and "half the
                // exec happened" were both true at once — the worst reading
                // for an operator importing a dump.
                if !connection.is_autocommit() {
                    return Err(d1_exec_error(
                        "exec cannot start inside an open transaction",
                    ));
                }
                d1_transaction_control(
                    scope,
                    connection,
                    D1TransactionOperation::Begin,
                    d1_exec_error,
                )?;
                let ran = as_user_sql(|| {
                    // SAFETY: the connection lives in DBS until close();
                    // every prepared statement is finalized on all paths.
                    unsafe {
                        d1_run_statements(scope, connection, &source, sql, *rows, d1_exec_error)
                    }
                });
                match ran {
                    Ok((count, results)) => {
                        d1_transaction_control(
                            scope,
                            connection,
                            D1TransactionOperation::Commit,
                            d1_exec_error,
                        )?;
                        Ok(D1Response::Exec {
                            count,
                            duration: started.elapsed().as_secs_f64() * 1000.0,
                            results,
                        })
                    }
                    Err(failure) => {
                        if !connection.is_autocommit() {
                            let _ = d1_transaction_control(
                                scope,
                                connection,
                                D1TransactionOperation::Rollback,
                                d1_exec_error,
                            );
                        }
                        Err(failure)
                    }
                }
            })
            .unwrap_or_else(|| Err(d1_exec_error(format!("no db for {scope}"))))
        }
        D1Request::Migrate { name, sql, table } => {
            if !d1_plain_identifier(table) {
                return Err(d1_error(format!(
                    "migrations_table {table:?} is not a plain identifier"
                )));
            }
            let source = CString::new(sql.as_str())
                .map_err(|error| d1_error(format!("invalid SQL text: {error}")))?;
            with_mut(scope, |connection| {
                // The transaction is what makes the durability claim true:
                // a migration that fails part-way rolls back whole, and the
                // operator fixes the file and re-runs. Without it the
                // statements that DID land are exactly the ones a re-run
                // trips over. BEGIN/COMMIT run outside `as_user_sql` -- they
                // are the engine's own bracket, not application SQL.
                if !connection.is_autocommit() {
                    return Err(d1_error(
                        "a migration cannot start inside an open transaction",
                    ));
                }
                // The authorizer denies Transaction actions outright -- that
                // is what keeps BEGIN out of application SQL -- so the
                // engine's own bracket must step around it, exactly as
                // `transaction_control` does.
                d1_transaction_control(scope, connection, D1TransactionOperation::Begin, d1_error)?;
                let applied = as_user_sql(|| {
                    // SAFETY: as for the exec mode above.
                    let (count, _) = unsafe {
                        d1_run_statements(scope, connection, &source, sql, false, d1_error)
                    }?;
                    // The bookkeeping row rides the same transaction. The
                    // name is a bound parameter, so a file name never
                    // reaches the SQL text.
                    connection
                        .execute(
                            &format!(
                                "CREATE TABLE IF NOT EXISTS \"{table}\" (\
                                 id INTEGER PRIMARY KEY AUTOINCREMENT, \
                                 name TEXT UNIQUE, \
                                 applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
                            ),
                            [],
                        )
                        .map_err(|error| d1_error(error.to_string()))?;
                    connection
                        .execute(
                            &format!("INSERT INTO \"{table}\" (name) VALUES (?)"),
                            [name],
                        )
                        .map_err(|error| d1_error(error.to_string()))?;
                    Ok(count)
                });
                match applied {
                    Ok(count) => {
                        d1_transaction_control(
                            scope,
                            connection,
                            D1TransactionOperation::Commit,
                            d1_error,
                        )?;
                        Ok(D1Response::Migrate {
                            count,
                            duration: started.elapsed().as_secs_f64() * 1000.0,
                        })
                    }
                    Err(failure) => {
                        // Keep the statement error. SQLite can already have
                        // rolled the transaction back, and a real rollback
                        // failure goes through the critical-error classifier.
                        if !connection.is_autocommit() {
                            let _ = d1_transaction_control(
                                scope,
                                connection,
                                D1TransactionOperation::Rollback,
                                d1_error,
                            );
                        }
                        Err(failure)
                    }
                }
            })
            .unwrap_or_else(|| Err(d1_error(format!("no db for {scope}"))))
        }
    }
}

fn d1_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn d1_database_size(connection: &mut Connection) -> u64 {
    without_sql_authorizer(connection, |connection| {
        connection
            .query_row(
                "SELECT (page_count - freelist_count) * page_size \
                 FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()",
                [],
                |row| row.get::<_, u64>(0),
            )
            .unwrap_or(0)
    })
}

fn d1_text(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).expect("a D1 answer is JSON")
}

/// The string-in, string-out wrapper the V8 op calls: `{ok: ...}` or
/// `{error: {family, message, cut}}`.
/// `blobs` has the bytes that the parameters name by their place.
pub fn d1_run_json(scope: &str, request: &str, blobs: &mut [bytes::Bytes]) -> String {
    #[derive(serde::Deserialize)]
    struct Batch<'a> {
        #[serde(borrow)]
        mode: std::borrow::Cow<'a, str>,
        #[serde(borrow, default)]
        statements: Vec<&'a serde_json::value::RawValue>,
    }
    let invalid = |error| d1_error(format!("invalid D1 request: {error}"));
    let response = match serde_json::from_str::<Batch>(request).map_err(invalid) {
        Ok(batch) if batch.mode == "batch" => d1_run_batch(scope, &batch.statements, blobs),
        Ok(_) => (serde_json::from_str::<D1Request>(request).map_err(invalid))
            .and_then(|request| d1_run(scope, &request, blobs)),
        Err(error) => Err(error),
    };
    match response {
        Ok(D1Response::Batch(results)) => format!("{{\"ok\":[{results}]}}"),
        Ok(response) => {
            // Written once: the rows can have 32 MiB.
            let mut text = b"{\"ok\":".to_vec();
            serde_json::to_writer(&mut text, &response).expect("a D1 result serializes");
            text.push(b'}');
            String::from_utf8(text).expect("JSON is UTF-8")
        }
        Err(failure) => {
            let (message, cut) = crate::engine_api::take_mark(&failure.message);
            serde_json::json!({
                "error": { "family": failure.family, "message": message, "cut": cut },
            })
            .to_string()
        }
    }
}

/// `Ok(Some(at_ms))` when an outermost commit published a dirty committed
/// alarm: the caller performs the arm-time wake-entry gate before acking the
/// transaction. Rollbacks restore previously committed (already covered)
/// state and never gate.
pub fn transaction_control(
    scope: &str,
    action: &str,
    nested: bool,
    savepoint: &str,
) -> Result<Option<i64>, String> {
    if let Some(error) = sql_critical_error(scope) {
        let result = match action {
            "rollback" => Ok(None),
            "rollback_explicit" => Err(error),
            "commit" => {
                Err("Cannot commit transaction due to an earlier SQL critical error".to_string())
            }
            _ => Err(error),
        };
        if result.is_ok() && !nested && action == "rollback" {
            publish_alarm_if_transaction_dirty(scope);
        }
        return result;
    }
    if nested
        && savepoint
            .strip_prefix("cells_tx_")
            .is_none_or(|suffix| suffix.parse::<u64>().is_err())
    {
        return Err("invalid storage transaction savepoint".to_string());
    }
    if action == "start" && !nested {
        let position = committed_position(scope);
        dbs(|d| {
            if let (Some(cell), Some(position)) = (d.borrow_mut().get_mut(scope), position) {
                cell.before_transaction = position;
            }
        });
    }
    let result = with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            let query = match (action, nested) {
                ("start", false) => "BEGIN IMMEDIATE".to_string(),
                ("start", true) => format!("SAVEPOINT {savepoint}"),
                ("commit", false) => "COMMIT".to_string(),
                ("commit", true) => format!("RELEASE {savepoint}"),
                ("rollback", false) => "ROLLBACK".to_string(),
                ("rollback_explicit", false) => "ROLLBACK".to_string(),
                ("rollback", true) => {
                    format!("ROLLBACK TO {savepoint}; RELEASE {savepoint}")
                }
                ("rollback_explicit", true) => {
                    format!("ROLLBACK TO {savepoint}; RELEASE {savepoint}")
                }
                _ => return Err("invalid storage transaction action".to_string()),
            };
            let ran = crate::lock_wait::write(connection, || connection.execute_batch(&query));
            ran.map_err(|error| {
                // A critical failure while committing or rolling back can make
                // SQLite destroy the whole transaction; classify it so the
                // actor poisons exactly like a mid-statement critical error.
                if action != "start" {
                    if let rusqlite::Error::SqliteFailure(failure, _) = &error {
                        // SAFETY: the handle belongs to this live connection.
                        let database = unsafe { connection.handle() };
                        return sqlite_operation_failure(
                            scope,
                            database,
                            true,
                            failure.extended_code,
                            "control storage transaction",
                        )
                        .to_string();
                    }
                }
                error.to_string()
            })
        })
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")));
    let result = result.map(|()| None);
    if result.is_ok() && !nested && matches!(action, "commit" | "rollback" | "rollback_explicit") {
        let published = publish_alarm_if_transaction_dirty(scope);
        if action == "commit" {
            return Ok(published);
        }
    }
    result
}

/// Remember that `event` opened the transaction which is open on `scope` now.
pub(crate) fn transaction_opened_by(scope: &str, event: Option<u64>) {
    dbs(|databases| {
        if let Some(cell) = databases.borrow_mut().get_mut(scope) {
            cell.transaction_event = event;
        }
    });
}

/// Roll back what `event` left open, and name the scopes. JavaScript that is cut
/// cannot do it: no `catch` or `finally` of it runs any more. The next event would
/// write into the open transaction, its proof would find nothing committed, and the
/// rows that it acknowledged would go with the connection.
pub(crate) fn roll_back_cut_transactions(event: u64) -> Vec<String> {
    let open: Vec<String> = dbs(|databases| {
        let databases = databases.borrow();
        let open = databases.iter().filter(|(_, cell)| {
            cell.transaction_event == Some(event) && !cell.connection.is_autocommit()
        });
        open.map(|(scope, _)| scope.clone()).collect()
    });
    for scope in &open {
        close_sql_cursors(scope);
        if let Err(error) = transaction_control(scope, "rollback", false, "") {
            // The object starts again on another connection.
            latch_critical_error(scope, &format!("roll back a cut transaction: {error}"));
        }
    }
    open
}

#[cfg(celld_internal_tests)]
pub fn set_query_only_for_test(scope: &str, enabled: bool) -> anyhow::Result<()> {
    with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            connection
                .pragma_update(None, "query_only", enabled)
                .map_err(Into::into)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(celld_internal_tests)]
pub fn set_max_page_count_for_test(scope: &str, pages: u32) -> anyhow::Result<()> {
    with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            connection
                .pragma_update(None, "max_page_count", pages)
                .map_err(Into::into)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(celld_internal_tests)]
pub fn set_write_fault_for_test(enabled: bool) {
    crate::fault::set_write_fault(enabled);
}

/// Shrink the page cache so a large write spills to disk mid-statement.
#[cfg(celld_internal_tests)]
pub fn set_cache_size_for_test(scope: &str, pages: i32) -> anyhow::Result<()> {
    with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            connection
                .pragma_update(None, "cache_size", pages)
                .map_err(Into::into)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Interrupt the next statement on `scope` through SQLite's real interrupt
/// machinery: a progress handler that aborts on its first callback.
#[cfg(celld_internal_tests)]
pub fn set_interrupt_fault_for_test(scope: &str, enabled: bool) -> anyhow::Result<()> {
    unsafe extern "C" fn interrupt(_: *mut std::ffi::c_void) -> std::ffi::c_int {
        1
    }
    with(scope, |connection| {
        // SAFETY: the handle belongs to this live connection.
        unsafe {
            let database = connection.handle();
            if enabled {
                rusqlite::ffi::sqlite3_progress_handler(
                    database,
                    1,
                    Some(interrupt),
                    std::ptr::null_mut(),
                );
            } else {
                rusqlite::ffi::sqlite3_progress_handler(database, 0, None, std::ptr::null_mut());
            }
        }
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Register `cells_nomem_for_test()`, a scalar that reports allocation failure
/// through SQLite's own OOM path (`sqlite3_result_error_nomem`).
#[cfg(celld_internal_tests)]
pub fn register_nomem_function_for_test(scope: &str) -> anyhow::Result<()> {
    unsafe extern "C" fn nomem(
        context: *mut rusqlite::ffi::sqlite3_context,
        _argc: std::ffi::c_int,
        _argv: *mut *mut rusqlite::ffi::sqlite3_value,
    ) {
        rusqlite::ffi::sqlite3_result_error_nomem(context);
    }
    with(scope, |connection| {
        // SAFETY: the handle belongs to this live connection; the function is
        // stateless.
        let rc = unsafe {
            rusqlite::ffi::sqlite3_create_function_v2(
                connection.handle(),
                c"cells_nomem_for_test".as_ptr(),
                0,
                rusqlite::ffi::SQLITE_UTF8,
                std::ptr::null_mut(),
                Some(nomem),
                None,
                None,
                None,
            )
        };
        anyhow::ensure!(
            rc == rusqlite::ffi::SQLITE_OK,
            "create nomem function: {rc}",
        );
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(celld_internal_tests)]
pub fn get(scope: &str, key: &str) -> Option<String> {
    with(scope, |c| {
        c.prepare_cached(KV_GET_SQL)
            .ok()?
            .query_row([scope, key], |r| r.get::<_, String>(0))
            .ok()
    })?
}

pub fn get_stored(scope: &str, key: &str) -> anyhow::Result<Option<StoredValue>> {
    with(scope, |c| {
        c.prepare_cached(KV_GET_SQL)?
            .query_row([scope, key], |row| Ok(stored_value(row.get_ref(0)?)))
            .optional()
            .map_err(Into::into)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(celld_internal_tests)]
pub fn key_names_for_test(scope: &str) -> anyhow::Result<Vec<String>> {
    with(scope, |connection| {
        let mut statement = connection.prepare("SELECT k FROM _cf_KV WHERE scope=?1 ORDER BY k")?;
        let rows = statement.query_map([scope], |row| row.get(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Fetch multiple keys in storage order, omitting absent keys. Duplicate input
/// keys are coalesced, matching Durable Object storage's map-like result.
#[cfg(celld_internal_tests)]
pub fn get_many(scope: &str, keys: &[String]) -> anyhow::Result<Vec<(String, String)>> {
    get_many_stored(scope, keys)?
        .into_iter()
        .map(|(key, value)| match value {
            StoredValue::LegacyJson(value) => Ok((key, value)),
            StoredValue::V8(_) => Err(anyhow::anyhow!(
                "structured-clone value cannot be read as legacy JSON",
            )),
        })
        .collect()
}

pub fn get_many_stored(scope: &str, keys: &[String]) -> anyhow::Result<Vec<(String, StoredValue)>> {
    let mut keys = keys.to_vec();
    keys.sort();
    keys.dedup();
    with(scope, |c| {
        let mut statement = c.prepare_cached(KV_GET_SQL)?;
        let mut values = Vec::new();
        for key in keys {
            if let Some(value) = statement
                .query_row(rusqlite::params![scope, key], |row| {
                    Ok(stored_value(row.get_ref(0)?))
                })
                .optional()?
            {
                values.push((key, value));
            }
        }
        Ok(values)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(celld_internal_tests)]
pub fn put(scope: &str, key: &str, val: &str) {
    with(scope, |c| {
        c.prepare_cached(KV_PUT_SQL)
            .and_then(|mut statement| statement.execute([scope, key, val]))
    });
}

/// Run an application-visible storage write and preserve a critical SQLite
/// failure before another API can reuse the connection. SQLite can end an
/// explicit transaction when a write returns FULL, IOERR, NOMEM, or
/// INTERRUPT. The caller can catch that statement error, so every write entry
/// point must reject a later mutation after the transaction has disappeared.
fn with_application_storage_write<T>(
    scope: &str,
    write: impl FnOnce(&mut Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    require_sql_healthy(scope).map_err(anyhow::Error::msg)?;
    with_mut(scope, |connection| {
        let started_in_transaction = !connection.is_autocommit();
        write(connection).inspect_err(|error| {
            let result_code = error.chain().find_map(|cause| {
                let rusqlite::Error::SqliteFailure(failure, _) =
                    cause.downcast_ref::<rusqlite::Error>()?
                else {
                    return None;
                };
                Some(failure.extended_code)
            });
            if let Some(result_code) = result_code {
                // SAFETY: the handle belongs to this live connection.
                let database = unsafe { connection.handle() };
                record_sqlite_operation_failure(
                    scope,
                    database,
                    started_in_transaction,
                    result_code,
                    &error.to_string(),
                );
            }
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn put_serialized(scope: &str, key: &str, value: &[u8]) -> anyhow::Result<()> {
    with_application_storage_write(scope, |c| {
        let mut statement = c.prepare_cached(KV_PUT_SQL)?;
        crate::lock_wait::write(c, || {
            statement.execute(rusqlite::params![scope, key, value])
        })
        .map(|_| ())
        .map_err(Into::into)
    })
}

/// Atomically apply a multi-key put.
#[cfg(celld_internal_tests)]
pub fn put_many(scope: &str, entries: &[(String, String)]) -> anyhow::Result<()> {
    if entries.is_empty() {
        return with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_mut(scope, |c| {
        without_sql_authorizer(c, |c| {
            if !c.is_autocommit() {
                return with_batch_savepoint(c, |c| {
                    let mut statement = c.prepare_cached(KV_PUT_SQL)?;
                    for (key, value) in entries {
                        statement.execute(rusqlite::params![scope, key, value])?;
                    }
                    Ok(())
                });
            }
            let transaction =
                c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            {
                let mut statement = transaction.prepare_cached(KV_PUT_SQL)?;
                for (key, value) in entries {
                    statement.execute(rusqlite::params![scope, key, value])?;
                }
            }
            transaction.commit()?;
            Ok(())
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// `BEGIN IMMEDIATE`, which waits for the lock also beside an open cursor.
fn immediate_transaction(connection: &Connection) -> rusqlite::Result<rusqlite::Transaction<'_>> {
    let begin = rusqlite::TransactionBehavior::Immediate;
    crate::lock_wait::write(connection, || {
        rusqlite::Transaction::new_unchecked(connection, begin)
    })
}

pub fn put_many_serialized(scope: &str, entries: &[(String, Vec<u8>)]) -> anyhow::Result<()> {
    if entries.is_empty() {
        return with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_application_storage_write(scope, |c| {
        without_sql_authorizer(c, |c| {
            let write = |c: &Connection| -> anyhow::Result<()> {
                let mut statement = c.prepare_cached(KV_PUT_SQL)?;
                for (key, value) in entries {
                    statement.execute(rusqlite::params![scope, key, value])?;
                }
                Ok(())
            };
            if !c.is_autocommit() {
                return with_batch_savepoint(c, write);
            }
            let transaction = immediate_transaction(c)?;
            write(&transaction)?;
            transaction.commit()?;
            Ok(())
        })
    })
}

pub fn delete(scope: &str, key: &str) -> anyhow::Result<bool> {
    with_application_storage_write(scope, |c| {
        let mut statement = c.prepare_cached(KV_DELETE_SQL)?;
        crate::lock_wait::write(c, || statement.execute([scope, key]))
            .map(|n| n > 0)
            .map_err(Into::into)
    })
}

/// Atomically delete multiple keys and return the number that existed.
pub fn delete_many(scope: &str, keys: &[String]) -> anyhow::Result<usize> {
    if keys.is_empty() {
        return with(scope, |_| 0).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_application_storage_write(scope, |c| {
        without_sql_authorizer(c, |c| {
            if !c.is_autocommit() {
                return with_batch_savepoint(c, |c| {
                    let mut statement = c.prepare_cached(KV_DELETE_SQL)?;
                    let mut deleted = 0;
                    for key in keys {
                        deleted += statement.execute(rusqlite::params![scope, key])?;
                    }
                    Ok(deleted)
                });
            }
            let transaction = immediate_transaction(c)?;
            let mut deleted = 0;
            {
                let mut statement = transaction.prepare_cached(KV_DELETE_SQL)?;
                for key in keys {
                    deleted += statement.execute(rusqlite::params![scope, key])?;
                }
            }
            transaction.commit()?;
            Ok(deleted)
        })
    })
}

/// List a half-open key range in bytewise SQLite text order.
#[cfg(celld_internal_tests)]
pub fn list(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, String)>> {
    list_with_options(scope, begin, end, None, None, limit, reverse)
}

/// List storage using the full Durable Object key-filter surface. Predicates
/// stay in SQLite so large objects are not materialized and filtered in V8.
#[cfg(celld_internal_tests)]
pub fn list_with_options(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, String)>> {
    list_stored_with_options(scope, begin, end, start_after, prefix, limit, reverse)?
        .into_iter()
        .map(|(key, value)| match value {
            StoredValue::LegacyJson(value) => Ok((key, value)),
            StoredValue::V8(_) => Err(anyhow::anyhow!(
                "structured-clone value cannot be read as legacy JSON",
            )),
        })
        .collect()
}

pub fn list_stored_with_options(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, StoredValue)>> {
    with(scope, |c| {
        let (query, parameters) =
            list_query(scope, begin, end, start_after, prefix, limit, reverse);
        let mut statement = c.prepare(&query)?;
        let rows = statement.query_map(rusqlite::params_from_iter(parameters), |row| {
            Ok((row.get(0)?, stored_value(row.get_ref(1)?)))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub(crate) fn list_query(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value;

    let order = if reverse { "DESC" } else { "ASC" };
    let mut query = String::from("SELECT k,v FROM _cf_KV WHERE scope=?");
    let mut parameters = vec![Value::Text(scope.to_string())];
    if let Some(begin) = begin {
        query.push_str(" AND k>=?");
        parameters.push(Value::Text(begin.to_string()));
    }
    if let Some(start_after) = start_after {
        query.push_str(" AND k>?");
        parameters.push(Value::Text(start_after.to_string()));
    }
    if let Some(end) = end {
        query.push_str(" AND k<?");
        parameters.push(Value::Text(end.to_string()));
    }
    if let Some(prefix) = prefix {
        query.push_str(" AND k>=?");
        parameters.push(Value::Text(prefix.to_string()));
        if let Some(upper_bound) = prefix_upper_bound(prefix) {
            query.push_str(" AND k<?");
            parameters.push(Value::Text(upper_bound));
        }
    }
    query.push_str(&format!(" ORDER BY k {order} LIMIT ?"));
    parameters.push(Value::Integer(
        limit.unwrap_or(usize::MAX).min(i64::MAX as usize) as i64,
    ));
    (query, parameters)
}

fn sqlite_failure(database: *mut rusqlite::ffi::sqlite3, operation: &str) -> anyhow::Error {
    // SAFETY: database is the live handle owned by the scope's Connection.
    let (code, detail) = unsafe {
        (
            rusqlite::ffi::sqlite3_errcode(database),
            CStr::from_ptr(rusqlite::ffi::sqlite3_errmsg(database)).to_string_lossy(),
        )
    };
    // SAFETY: as above.
    let extended = unsafe { rusqlite::ffi::sqlite3_extended_errcode(database) };
    match statement_limit::failure(code) {
        Some(limit) => anyhow::anyhow!("{operation}: {limit}"),
        None if extended == rusqlite::ffi::SQLITE_BUSY_SNAPSHOT => {
            anyhow::anyhow!("{operation}: {}", crate::lock_wait::BEHIND_A_COMMIT)
        }
        None => anyhow::anyhow!("{operation}: {detail}"),
    }
}

pub fn sql_critical_error(scope: &str) -> Option<String> {
    latched_error(scope).map(|(error, _)| error)
}

/// The error of the database of `scope`, and whether the stop of the node caused it.
fn latched_error(scope: &str) -> Option<(String, bool)> {
    sql_critical_errors(|errors| {
        let errors = errors.borrow();
        errors
            .get(scope)
            .map(|error| crate::engine_api::take_mark(error))
    })
}

/// [`sql_critical_error`] for the caller of the cell.
pub(crate) fn sql_critical_failure(scope: &str) -> Option<anyhow::Error> {
    latched_error(scope).map(|(error, cut)| match cut {
        true => crate::engine_api::CutByStop(error).into(),
        false => anyhow::anyhow!(error),
    })
}

fn require_sql_healthy(scope: &str) -> Result<(), String> {
    match sql_critical_error(scope) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn record_sqlite_operation_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
    error: &str,
) {
    // The classification is sans-IO (`celld_logic::sqlite`); only the autocommit
    // read is FFI. Pin the reified codes against rusqlite's at COMPILE time, so
    // a drift is a build error, not a debug-only surprise.
    const _: () = assert!(
        celld_logic::sqlite::SQLITE_FULL == rusqlite::ffi::SQLITE_FULL
            && celld_logic::sqlite::SQLITE_IOERR == rusqlite::ffi::SQLITE_IOERR
            && celld_logic::sqlite::SQLITE_NOMEM == rusqlite::ffi::SQLITE_NOMEM
            && celld_logic::sqlite::SQLITE_INTERRUPT == rusqlite::ffi::SQLITE_INTERRUPT,
    );
    let now_autocommit = unsafe { rusqlite::ffi::sqlite3_get_autocommit(database) != 0 };
    if celld_logic::sqlite::poisons_actor(result_code, started_in_transaction, now_autocommit) {
        latch_critical_error(scope, error);
    }
}

fn sqlite_operation_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
    operation: &str,
) -> anyhow::Error {
    let error = sqlite_failure(database, operation);
    record_sqlite_operation_failure(
        scope,
        database,
        started_in_transaction,
        result_code,
        &error.to_string(),
    );
    error
}

/// On failure this returns the raw result code and formats nothing, because
/// its callers disagree on message shape: the KV cursor paths prefix the
/// internal step, and D1 must not — applications match on SQLite's text, and
/// a D1 bind that surfaced "bind sync KV cursor: ..." pointed the reader at
/// a KV cursor no D1 request ever touches.
unsafe fn bind_cursor_value(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    index: i32,
    value: &rusqlite::types::Value,
) -> Result<(), i32> {
    use rusqlite::types::Value;
    let result = match value {
        Value::Null => rusqlite::ffi::sqlite3_bind_null(statement, index),
        Value::Integer(value) => rusqlite::ffi::sqlite3_bind_int64(statement, index, *value),
        Value::Real(value) => rusqlite::ffi::sqlite3_bind_double(statement, index, *value),
        Value::Text(value) => rusqlite::ffi::sqlite3_bind_text(
            statement,
            index,
            value.as_ptr().cast(),
            value.len().min(i32::MAX as usize) as i32,
            rusqlite::ffi::SQLITE_TRANSIENT(),
        ),
        Value::Blob(value) => rusqlite::ffi::sqlite3_bind_blob(
            statement,
            index,
            value.as_ptr().cast(),
            value.len().min(i32::MAX as usize) as i32,
            rusqlite::ffi::SQLITE_TRANSIENT(),
        ),
    };
    if result == rusqlite::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(result)
    }
}

fn close_sync_list_cursors(scope: &str) {
    sync_list_cursors(|cursors| {
        cursors
            .borrow_mut()
            .retain(|_, cursor| cursor.scope != scope);
    });
}

fn close_sql_cursors(scope: &str) {
    sql_cursors(|cursors| {
        cursors
            .borrow_mut()
            .retain(|_, cursor| cursor.scope != scope);
    });
}

pub fn sync_list_start(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<u64> {
    close_sync_list_cursors(scope);
    with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"))?;
    // Give SQLite one bound per direction. With redundant range/prefix
    // predicates it can seek to the original lower bound, then scan and
    // filter every previously returned key on each next() (quadratic work).
    let lower = match (begin.max(prefix), start_after) {
        (Some(begin), Some(after)) if begin > after => Bound::Included(begin.to_string()),
        (_, Some(after)) => Bound::Excluded(after.to_string()),
        (Some(begin), None) => Bound::Included(begin.to_string()),
        (None, None) => Bound::Unbounded,
    };
    let end = end
        .map(str::to_string)
        .into_iter()
        .chain(prefix.and_then(prefix_upper_bound))
        .min();
    let cursor = SyncListCursor {
        scope: scope.to_string(),
        lower,
        end,
        remaining: limit.unwrap_or(usize::MAX).min(i64::MAX as usize),
        reverse,
    };
    let id = NEXT_SYNC_LIST_CURSOR.fetch_add(1, Ordering::Relaxed);
    sync_list_cursors(|cursors| cursors.borrow_mut().insert(id, cursor));
    Ok(id)
}

pub fn sync_list_next(cursor_id: u64) -> anyhow::Result<Option<(String, StoredValue)>> {
    sync_list_cursors(|cursors| {
        let mut cursors = cursors.borrow_mut();
        let cursor = cursors
            .get_mut(&cursor_id)
            .ok_or_else(|| anyhow::anyhow!("sync KV cursor was invalidated"))?;
        if cursor.remaining == 0 {
            cursors.remove(&cursor_id);
            return Ok(None);
        }
        let result = with(&cursor.scope, |connection| -> anyhow::Result<_> {
            let (begin, start_after) = match &cursor.lower {
                Bound::Included(key) => (Some(key.as_str()), None),
                Bound::Excluded(key) => (None, Some(key.as_str())),
                Bound::Unbounded => (None, None),
            };
            let (query, parameters) = list_query(
                &cursor.scope,
                begin,
                cursor.end.as_deref(),
                start_after,
                None,
                Some(1),
                cursor.reverse,
            );
            // query_row resets the statement before returning. A cached,
            // reset statement holds no read snapshot between iterator steps.
            let mut statement = connection.prepare_cached(&query)?;
            Ok(statement
                .query_row(rusqlite::params_from_iter(parameters), |row| {
                    Ok((row.get::<_, String>(0)?, stored_value(row.get_ref(1)?)))
                })
                .optional()?)
        })
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {}", cursor.scope)));
        match result {
            Ok(Some((key, value))) => {
                // The returned key already satisfies every original bound.
                // Tighten only the bound in the traversal direction, so a
                // delete or insert before this position cannot shift an offset.
                if cursor.reverse {
                    cursor.end = Some(key.clone());
                } else {
                    cursor.lower = Bound::Excluded(key.clone());
                }
                cursor.remaining -= 1;
                Ok(Some((key, value)))
            }
            other => {
                cursors.remove(&cursor_id);
                other
            }
        }
    })
}

/// Smallest string strictly above every string beginning with `prefix` under
/// SQLite's default binary UTF-8 collation.
fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut characters = prefix.chars().collect::<Vec<_>>();
    for index in (0..characters.len()).rev() {
        let mut next = characters[index] as u32 + 1;
        while next <= char::MAX as u32 {
            if let Some(character) = char::from_u32(next) {
                characters.truncate(index);
                characters.push(character);
                return Some(characters.into_iter().collect());
            }
            next += 1;
        }
    }
    None
}

/// A local SQLite transaction implementing the portable portion of Workerd's
/// ActorCache transaction contract.
#[cfg(celld_internal_tests)]
pub struct KvTransaction<'connection> {
    scope: String,
    transaction: rusqlite::Transaction<'connection>,
}

#[cfg(celld_internal_tests)]
impl KvTransaction<'_> {
    pub fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        match self
            .transaction
            .prepare_cached(KV_GET_SQL)?
            .query_row(rusqlite::params![self.scope, key], |row| row.get(0))
        {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub fn get_many(&self, keys: &[String]) -> anyhow::Result<Vec<(String, String)>> {
        let mut keys = keys.to_vec();
        keys.sort();
        keys.dedup();
        let mut statement = self.transaction.prepare_cached(KV_GET_SQL)?;
        let mut values = Vec::new();
        for key in keys {
            if let Some(value) = statement
                .query_row(rusqlite::params![self.scope, key], |row| {
                    row.get::<_, String>(0)
                })
                .optional()?
            {
                values.push((key, value));
            }
        }
        Ok(values)
    }

    pub fn put(&self, key: &str, value: &str) -> anyhow::Result<()> {
        self.transaction
            .prepare_cached(KV_PUT_SQL)?
            .execute(rusqlite::params![self.scope, key, value])?;
        Ok(())
    }

    pub fn put_many(&self, entries: &[(String, String)]) -> anyhow::Result<()> {
        let mut statement = self.transaction.prepare_cached(KV_PUT_SQL)?;
        for (key, value) in entries {
            statement.execute(rusqlite::params![self.scope, key, value])?;
        }
        Ok(())
    }

    pub fn delete_many(&self, keys: &[String]) -> anyhow::Result<usize> {
        let mut statement = self.transaction.prepare_cached(KV_DELETE_SQL)?;
        let mut deleted = 0;
        for key in keys {
            deleted += statement.execute(rusqlite::params![self.scope, key])?;
        }
        Ok(deleted)
    }

    pub fn get_alarm(&self) -> anyhow::Result<Option<i64>> {
        Ok(self
            .transaction
            .query_row(
                "SELECT at_ms FROM _cf_ALARM WHERE scope=?1",
                [self.scope.as_str()],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn set_alarm(&self, at_ms: i64) -> anyhow::Result<()> {
        self.transaction.execute(
            "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation) \
             VALUES(?1,?2,0,0,random()) \
             ON CONFLICT(scope) DO UPDATE SET \
               at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
            rusqlite::params![self.scope, at_ms],
        )?;
        Ok(())
    }

    pub fn delete_alarm(&self) -> anyhow::Result<()> {
        self.transaction.execute(
            "DELETE FROM _cf_ALARM WHERE scope=?1",
            [self.scope.as_str()],
        )?;
        Ok(())
    }

    pub fn list(
        &self,
        begin: Option<&str>,
        end: Option<&str>,
        limit: Option<usize>,
        reverse: bool,
    ) -> anyhow::Result<Vec<(String, String)>> {
        let order = if reverse { "DESC" } else { "ASC" };
        let query = format!(
            "SELECT k,v FROM _cf_KV \
             WHERE scope=?1 AND (?2 IS NULL OR k>=?2) AND (?3 IS NULL OR k<?3) \
             ORDER BY k {order} LIMIT ?4",
        );
        let mut statement = self.transaction.prepare(&query)?;
        let rows = statement.query_map(
            rusqlite::params![
                self.scope,
                begin,
                end,
                limit.unwrap_or(usize::MAX).min(i64::MAX as usize) as i64,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

/// Run a KV transaction and commit only if the callback succeeds.
#[cfg(celld_internal_tests)]
pub fn transaction<T>(
    scope: &str,
    callback: impl FnOnce(&KvTransaction<'_>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    with_mut(scope, |connection| {
        without_sql_authorizer(connection, |connection| {
            let transaction =
                connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let transaction = KvTransaction {
                scope: scope.to_string(),
                transaction,
            };
            let value = callback(&transaction)?;
            transaction.transaction.commit()?;
            Ok(value)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Persist the optional human-readable name associated with an idFromName()
/// actor. This is runtime identity metadata, not user storage, so deleteAll()
/// must not remove it.
pub fn set_actor_name(scope: &str, name: &str) -> anyhow::Result<()> {
    with(scope, |connection| -> anyhow::Result<()> {
        crate::lock_wait::write(connection, || {
            connection.execute(
                "INSERT INTO _cf_METADATA(scope, actor_name) VALUES(?1, ?2) \
                 ON CONFLICT(scope) DO NOTHING",
                rusqlite::params![scope, name],
            )
        })?;
        let stored: Option<String> = connection
            .query_row(
                "SELECT actor_name FROM _cf_METADATA WHERE scope=?1",
                [scope],
                |row| row.get(0),
            )
            .optional()?;
        if stored.as_deref() != Some(name) {
            anyhow::bail!("actor name conflicts with persisted identity for {scope}");
        }
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn get_actor_name(scope: &str) -> anyhow::Result<Option<String>> {
    with(scope, |connection| {
        connection
            .query_row(
                "SELECT actor_name FROM _cf_METADATA WHERE scope=?1",
                [scope],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Delete all user storage, optionally deleting the alarm. Workerd's
/// ActorCache exposes this distinction internally; compatibility flags decide
/// which form the public JS deleteAll() operation selects.
pub fn delete_all_with_alarm(scope: &str, delete_alarm: bool) -> anyhow::Result<()> {
    // SQLite drops no table while a statement of its connection still reads. As in
    // workerd, a cursor from before fails when it is read on.
    close_sql_cursors(scope);
    let result = with_application_storage_write(scope, |c| -> anyhow::Result<()> {
        let mut statement = c.prepare(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        )?;
        let tables = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        without_sql_authorizer(c, |c| {
            c.execute_batch("PRAGMA foreign_keys=OFF;")?;
            crate::lock_wait::write(c, || c.execute_batch("BEGIN IMMEDIATE;"))?;
            let result = (|| -> anyhow::Result<()> {
                for table in tables {
                    if matches!(table.as_str(), "_cf_METADATA" | "_cf_WAKE" | "_cf_ALARM") {
                        continue;
                    }
                    // The ltx replicator owns its control tables. Dropping
                    // them here fails every subsequent WAL capture for the
                    // cell ("no such table: _litestream_seq") until the
                    // database is reopened, which also wedges the output
                    // gate: writes after deleteAll() can never prove durable.
                    if celld_ltx::db::is_control_table(&table) {
                        continue;
                    }
                    let quoted = table.replace('"', "\"\"");
                    c.execute_batch(&format!("DROP TABLE IF EXISTS \"{quoted}\";"))?;
                }
                if delete_alarm {
                    c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", [scope])?;
                }
                c.execute_batch("COMMIT;")?;
                schema(c)?;
                Ok(())
            })();
            if result.is_err() {
                let _ = c.execute_batch("ROLLBACK;");
            }
            let _ = c.execute_batch("PRAGMA foreign_keys=ON;");
            result
        })
    });
    if result.is_ok() && delete_alarm {
        publish_alarm(scope);
    }
    result
}

// An alarm write that fails must reach the caller: setAlarm is a durability
// promise, and a swallowed SQLITE_FULL here resolved the JS promise while
// persisting nothing, then republished the stale committed state.
//
// Returns the committed alarm value when the write committed immediately
// (autocommit): the caller performs the arm-time wake-entry gate before
// acking. `None` means the write is deferred inside an explicit transaction;
// the gate runs at that transaction's commit instead.
pub fn set_alarm(scope: &str, at_ms: i64) -> anyhow::Result<Option<i64>> {
    with_application_storage_write(scope, |c| {
        crate::lock_wait::write(c, || {
            c.execute(
                "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation) \
                 VALUES(?1,?2,0,0,random()) \
                 ON CONFLICT(scope) DO UPDATE SET \
                   at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
                rusqlite::params![scope, at_ms],
            )
        })
        .map(|_| ())
        .map_err(Into::into)
    })?;
    Ok(publish_alarm(scope))
}

pub fn get_alarm(scope: &str) -> Option<i64> {
    let alarm = alarm_state(scope);
    let hidden_during_handler = active_alarms(|alarms| {
        alarms
            .borrow()
            .get(scope)
            .is_some_and(|active| active.generation == alarm.map(|(_, generation)| generation))
    });
    if hidden_during_handler {
        None
    } else {
        alarm.map(|(at_ms, _)| at_ms)
    }
}

pub fn delete_alarm(scope: &str) -> anyhow::Result<()> {
    with_application_storage_write(scope, |c| {
        let delete = "DELETE FROM _cf_ALARM WHERE scope=?1";
        crate::lock_wait::write(c, || c.execute(delete, [scope]))
            .map(|_| ())
            .map_err(Into::into)
    })?;
    let _ = publish_alarm(scope); // a delete loosens: never gated
    Ok(())
}

/// Drain the alarm moves committed since the last take, in this isolate.
///
/// Called at the end of every cell turn, under the isolate lock like all
/// storage. Only an alarm mutation fills the map, so the ordinary request
/// path pays one empty-map read and no SQLite.
pub fn take_alarm_moves() -> Vec<(String, celld_logic::wake::AlarmSnapshot)> {
    alarm_moves(|moves| moves.borrow_mut().drain().collect())
}

/// Publish committed alarm state to the watcher. Returns the committed value
/// (`-1` for none) when publication happened, `None` when the mutation is
/// still inside an explicit transaction (published at its boundary) or the
/// db is gone. The returned value drives the arm-time wake-entry gate.
fn publish_alarm(scope: &str) -> Option<i64> {
    // A storage transaction may call setAlarm()/deleteAlarm() several times
    // before committing or may roll them back. Publish only committed state;
    // the outer transaction boundary reconciles the watcher after either
    // commit or rollback.
    let state = with(scope, |connection| {
        if connection.is_autocommit() {
            Ok(connection
                .query_row(
                    "SELECT at_ms FROM _cf_ALARM WHERE scope=?1",
                    [scope],
                    |row| row.get::<_, i64>(0),
                )
                .ok()
                .unwrap_or(-1))
        } else {
            Err(())
        }
    });
    let at_ms = match state {
        Some(Ok(at_ms)) => at_ms,
        Some(Err(())) => {
            alarm_dirty(|dirty| {
                dirty.borrow_mut().insert(scope.to_string());
            });
            return None;
        }
        None => return None,
    };
    alarm_dirty(|dirty| {
        dirty.borrow_mut().remove(scope);
    });
    match alarm_snapshot(scope) {
        Ok(snapshot) => alarm_moves(|moves| {
            moves.borrow_mut().insert(scope.to_string(), snapshot);
        }),
        Err(error) => {
            tracing::warn!(%scope, %error, "committed alarm snapshot could not be published")
        }
    }
    Some(at_ms)
}

fn publish_alarm_if_transaction_dirty(scope: &str) -> Option<i64> {
    let dirty = alarm_dirty(|scopes| scopes.borrow().contains(scope));
    if dirty {
        publish_alarm(scope)
    } else {
        None
    }
}

/// Scheduled time and retry count for an alarm due at/before `now_ms`.
pub fn due_alarm_entry(scope: &str, now_ms: i64) -> Option<(i64, i64)> {
    with(scope, |c| {
        c.query_row(
            "SELECT at_ms,retry FROM _cf_ALARM WHERE scope=?1 AND at_ms<=?2",
            rusqlite::params![scope, now_ms],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok()
    })
    .flatten()
}

fn alarm_state(scope: &str) -> Option<(i64, i64)> {
    with(scope, |connection| {
        connection
            .query_row(
                "SELECT at_ms,generation FROM _cf_ALARM WHERE scope=?1",
                [scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok()
    })?
}

/// The persisted alarm in a restored cell DB, read directly by path — the
/// activation executor seeds the lifecycle Cell's alarm mirror from this at
/// restore time, before the isolate opens the scope's `with` connection. Read
/// only; the connection is dropped before `spawn_cell` opens the same file.
/// Returns (due_wall_ms, generation, retry, counted_retry); `None` if unarmed.
/// A paged restore's file is sparse behind `vfs`; a plain open of it reads
/// holes and silently drops the alarm. That open must also be read-write:
/// faulting hydrates the local file, which a read-only descriptor cannot.
pub fn persisted_alarm(
    db_path: &str,
    scope: &str,
    vfs: Option<&str>,
) -> Option<(i64, i64, u32, u32)> {
    let connection = match vfs {
        Some(vfs) => connect(db_path, Some(vfs)).ok()?,
        None => rusqlite::Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .ok()?,
    };
    connection
        .query_row(
            "SELECT at_ms,generation,retry,counted_retry FROM _cf_ALARM WHERE scope=?1",
            [scope],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get::<_, i64>(2)? as u32,
                    row.get::<_, i64>(3)? as u32,
                ))
            },
        )
        .ok()
}

/// Enter an alarm handler. Until the handler changes the alarm, `getAlarm()`
/// observes null as required by the Durable Object contract.
pub fn begin_alarm_handler(scope: &str, fired_at_ms: i64) {
    let generation = alarm_state(scope).map(|(_, generation)| generation);
    active_alarms(|alarms| {
        alarms.borrow_mut().insert(
            scope.to_string(),
            ActiveAlarm {
                fired_at_ms,
                generation,
            },
        );
    });
}

pub fn active_alarm_scheduled_time(scope: &str) -> Option<i64> {
    active_alarms(|alarms| alarms.borrow().get(scope).map(|active| active.fired_at_ms))
}

/// Finish an alarm handler. A successful handler consumes its original alarm;
/// a failed handler reschedules it. Any alarm explicitly changed by the
/// handler wins over automatic cleanup or retry.
pub fn finish_alarm_handler(scope: &str, succeeded: bool, now_ms: i64) {
    finish_alarm_handler_with_retry_policy(scope, succeeded, now_ms, true);
}

/// The row still says that the alarm is due, so the alarm runs again. The core
/// sees the same row and lets it wait (`unrecorded_alarm`).
fn warn_of_unrecorded_alarm(scope: &str, written: Option<rusqlite::Result<usize>>) {
    if let Some(Err(error)) = written {
        tracing::warn!(scope, %error, "the end of an alarm could not be recorded; it runs again");
    }
}

pub fn finish_alarm_handler_with_retry_policy(
    scope: &str,
    succeeded: bool,
    now_ms: i64,
    retry_counts_against_limit: bool,
) {
    let active = active_alarms(|alarms| alarms.borrow_mut().remove(scope));
    let Some(active) = active else {
        return;
    };
    let current_generation = alarm_state(scope).map(|(_, generation)| generation);
    if active.generation != current_generation {
        return;
    }
    if succeeded {
        let deleted = with(scope, |connection| {
            crate::lock_wait::write(connection, || {
                connection.execute(
                    "DELETE FROM _cf_ALARM WHERE scope=?1 AND at_ms=?2",
                    rusqlite::params![scope, active.fired_at_ms],
                )
            })
        });
        warn_of_unrecorded_alarm(scope, deleted);
        publish_alarm(scope);
    } else {
        bump_alarm_with_policy(scope, now_ms, retry_counts_against_limit);
    }
}

/// Delete the fired alarm unless the handler re-armed it to the future.
#[cfg(celld_internal_tests)]
pub fn clear_alarm_if_due(scope: &str, fired_at_ms: i64) {
    with(scope, |c| {
        c.execute(
            "DELETE FROM _cf_ALARM WHERE scope=?1 AND at_ms<=?2",
            rusqlite::params![scope, fired_at_ms],
        )
    });
    publish_alarm(scope);
}

pub fn bump_alarm_with_policy(scope: &str, now_ms: i64, counts_against_limit: bool) {
    let written = with(scope, |c| {
        let (retry, counted_retry): (i64, i64) = c
            .query_row(
                "SELECT retry,counted_retry FROM _cf_ALARM WHERE scope=?1",
                [scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap_or((0, 0));
        // The schedule is sans-IO (`celld_logic::alarm::alarm_retry`); this fn
        // is its executor, reading the counters and writing the new row.
        let next =
            celld_logic::alarm::alarm_retry(now_ms, retry, counted_retry, counts_against_limit);
        crate::lock_wait::write(c, || match next {
            None => c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", [scope]),
            Some(at_ms) => c.execute(
                "UPDATE _cf_ALARM SET at_ms=?2, retry=retry+1, \
                   counted_retry=counted_retry+?3 WHERE scope=?1",
                rusqlite::params![scope, at_ms, i64::from(counts_against_limit)],
            ),
        })
    });
    warn_of_unrecorded_alarm(scope, written);
    publish_alarm(scope);
}

#[cfg(celld_internal_tests)]
include!(env!("CELLD_INTERNAL_STORAGE_OBSERVERS"));
