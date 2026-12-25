// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An SQL file goes into a database as one transaction: all of it, or nothing.
//!
//! The file is read as it arrives, one statement at a time. Its statements have the
//! guards of the statements of the application, and foreign keys are enforced as at
//! Cloudflare: `PRAGMA defer_foreign_keys` puts the check off to the end, and
//! `ON DELETE CASCADE` runs all the same.
//!
//! A file that begins with `PRAGMA foreign_keys=OFF` is a dump of SQLite. Its tables can
//! come before the ones that they refer to, and nothing cascades. Such a file is checked
//! after its end, and rows that referred to nothing before it do not count.
//!
//! The database is closed to the application meanwhile, as at Cloudflare. The outcome is
//! a row of the same transaction, so no crash can part the two.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rusqlite::{hooks::AuthContext, hooks::Authorization, Connection, OptionalExtension as _};

use super::statements::{Broken, Statements};

/// The most bytes of one statement, as in D1.
const STATEMENT_BYTES: usize = 100_000;

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct Loaded {
    pub statements: u64,
    /// Rows that the statements inserted, updated or deleted. D1 of celld calls the same
    /// number `rows_written`.
    pub changes: u64,
    /// Counted as D1 counts it for a query.
    pub rows_read: u64,
    /// How long the file and its checks took, without the wait for the proof.
    pub duration_ms: u64,
    /// The size of the database after it, in bytes.
    pub size: u64,
    /// Tables of the file with a foreign key that SQLite cannot check, and why.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<String>,
}

/// Why nothing of the file is in the database.
#[derive(Debug)]
pub enum Error {
    /// The statement of this number, from 1, at this line of the file.
    Statement {
        number: u64,
        line: u64,
        why: String,
    },
    File(Broken),
    /// Rows of the file refer to others that are not there.
    ForeignKey(String),
    /// The file did not arrive to its end.
    Cut(String),
    /// It was given up: its time, the disk, or the node that stops.
    Ended(String),
    Database(rusqlite::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Statement { number, line, why } => {
                write!(f, "statement {number} at line {line}: {why}")
            }
            Error::File(broken) => broken.fmt(f),
            Error::ForeignKey(why) => write!(f, "FOREIGN KEY constraint failed: {why}"),
            Error::Cut(why) => write!(f, "the file did not arrive whole: {why}"),
            Error::Ended(why) => f.write_str(why),
            Error::Database(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

impl From<Broken> for Error {
    fn from(broken: Broken) -> Self {
        Error::File(broken)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Error::Database(error)
    }
}

/// An import that runs, as others see it.
#[derive(Debug, Default)]
pub struct Running {
    pub id: String,
    pub bytes: AtomicU64,
    pub statements: AtomicU64,
    /// It is in the database, and not yet proven.
    pub committed: AtomicBool,
    /// Its end was asked for.
    pub ended: AtomicBool,
}

impl Running {
    /// The node stops, or the cell leaves it.
    pub fn is_over(&self) -> bool {
        self.ended.load(Ordering::SeqCst) || crate::statement_limit::stops()
    }
}

/// How long an import may take, with the wait for its proof.
pub fn longest() -> anyhow::Result<Duration> {
    let seconds = crate::env_vars::positive_or("CELLD_DATA_IMPORT_TIMEOUT_S", 3600)?;
    Ok(Duration::from_secs(seconds))
}

/// When an import has to end before the file does.
pub struct Limits {
    running: Arc<Running>,
    directory: PathBuf,
    wal: PathBuf,
    wal_before: u64,
    began: Instant,
    longest: Duration,
    /// What it says when that is over.
    late: &'static str,
    /// Free bytes that stay for the other cells.
    spare: u64,
    disk_seen_ms: AtomicU64,
}

impl Limits {
    pub fn start(database: &Path, running: Arc<Running>) -> anyhow::Result<Self> {
        let mut wal = database.as_os_str().to_owned();
        wal.push("-wal");
        let wal = PathBuf::from(wal);
        Ok(Self {
            running,
            directory: database.parent().unwrap_or(Path::new("/")).to_owned(),
            wal_before: std::fs::metadata(&wal).map_or(0, |file| file.len()),
            wal,
            began: Instant::now(),
            longest: longest()?,
            late: "it took longer than CELLD_DATA_IMPORT_TIMEOUT_S",
            spare: crate::node_log::scratch::FREE_BYTES,
            disk_seen_ms: AtomicU64::new(0),
        })
    }

    fn reached(&self) -> Option<String> {
        let took = self.began.elapsed();
        if self.running.is_over() {
            return Some("the node gave the import up, because it stops or the cell leaves".into());
        }
        if took >= self.longest {
            return Some(self.late.into());
        }
        let now = took.as_millis() as u64 + 100;
        if now - self.disk_seen_ms.load(Ordering::Relaxed) < 100 {
            return None;
        }
        self.disk_seen_ms.store(now, Ordering::Relaxed);
        self.is_disk_short()
            .then(|| "the disk of the node has no room for this import".into())
    }

    /// The WAL comes twice more after the commit: into the database, and into the file
    /// that goes to the bucket.
    fn is_disk_short(&self) -> bool {
        let wal = std::fs::metadata(&self.wal).map_or(0, |file| file.len());
        let more = wal.saturating_sub(self.wal_before).saturating_mul(2);
        crate::node_log::scratch::space(&self.directory)
            .is_ok_and(|disk| disk.free < self.spare.saturating_add(more))
    }

    /// These limits for SQL that writes, with a time of its own.
    pub fn within(mut self, longest: Duration) -> Self {
        self.longest = longest;
        self.late = "it took longer than timeout_ms, which is 30000 if it is not given";
        self
    }

    /// Why the work has to end now, if it has to.
    pub fn over(&self) -> Option<String> {
        self.reached()
    }

    fn check(&self) -> Result<(), Error> {
        self.reached().map_or(Ok(()), |why| Err(Error::Ended(why)))
    }
}

type NoGuard = fn(AuthContext<'_>) -> Authorization;

/// Run the file on a connection of its own, which has been through
/// [`crate::storage::guard_engine`] and has no transaction. An error undoes everything.
pub fn load(
    db: &mut Connection,
    pieces: impl IntoIterator<Item = Result<Vec<u8>, String>>,
    limits: Limits,
) -> Result<Loaded, Error> {
    let mut pieces = pieces.into_iter();
    let (begin, is_dump) = beginning(&mut pieces);
    let pieces = begin.into_iter().chain(pieces);
    let limits = Arc::new(limits);
    let asked = limits.clone();
    db.progress_handler(10_000, Some(move || asked.reached().is_some()))?;
    let loaded = transact(db, pieces, is_dump, &limits);
    db.authorizer(None::<NoGuard>)?;
    // The rows that the commit refused have to be named before they are undone.
    let refused = matches!(&loaded, Err(Error::Database(error)) if is_foreign_key(error));
    let broken = match refused && !is_dump && !db.is_autocommit() {
        true => broken_references(db)?,
        false => Vec::new(),
    };
    if !db.is_autocommit() {
        db.execute_batch("ROLLBACK")?;
    }
    let loaded = match refused && !is_dump {
        true => Err(Error::ForeignKey(first_new(db, broken)?)),
        false => loaded,
    };
    db.progress_handler(0, None::<fn() -> bool>)?;
    // SQLite says no more than that it was interrupted.
    loaded.map_err(|error| match (&error, limits.reached()) {
        (Error::Statement { .. } | Error::Database(_), Some(why)) => Error::Ended(why),
        _ => error,
    })
}

fn transact(
    db: &mut Connection,
    pieces: impl IntoIterator<Item = Result<Vec<u8>, String>>,
    is_dump: bool,
    limits: &Limits,
) -> Result<Loaded, Error> {
    db.pragma_update(None, "foreign_keys", !is_dump)?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    let begun = Instant::now();
    let mut phase = begun;
    let mut took = || {
        std::mem::replace(&mut phase, Instant::now())
            .elapsed()
            .as_millis() as u64
    };
    if is_dump {
        note_broken_references(db)?;
    }
    let check_before_ms = took();
    let before = db.total_changes();
    crate::storage::guard_sql(db).map_err(|error| Error::Ended(format!("{error:#}")))?;
    let (statements, rows_read) = run(db, pieces, limits)?;
    // What follows is of celld.
    db.authorizer(None::<NoGuard>)?;
    let changes = db.total_changes() - before;
    let file_ms = took();
    let unchecked = match is_dump {
        true => new_unchecked_tables(db)?,
        false => Vec::new(),
    };
    let check_ms = took();
    db.execute_batch(OUTCOMES)?;
    let size = "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size";
    let size = db.query_row(size, [], |row| row.get(0))?;
    let loaded = Loaded {
        statements,
        changes,
        rows_read,
        duration_ms: begun.elapsed().as_millis() as u64,
        size,
        unchecked,
    };
    db.execute(
        "INSERT INTO _cf_IMPORT (id, statements, changes, rows_read, duration_ms, size, unchecked)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            &limits.running.id,
            statements,
            changes,
            rows_read,
            loaded.duration_ms,
            size,
            serde_json::json!(loaded.unchecked).to_string(),
        ),
    )?;
    db.execute(
        "DELETE FROM _cf_IMPORT WHERE at <= (SELECT max(at) FROM _cf_IMPORT) - ?",
        [KEPT as i64],
    )?;
    limits.check()?;
    db.execute_batch("COMMIT")?;
    tracing::info!(
        event = "import_committed",
        id = limits.running.id,
        statements,
        changes,
        size,
        check_before_ms,
        file_ms,
        check_ms,
        commit_ms = took(),
        "an import is in the database"
    );
    Ok(loaded)
}

/// How many outcomes are kept, for a control plane that asks late.
pub const KEPT: usize = 16;

const OUTCOMES: &str = "CREATE TABLE IF NOT EXISTS _cf_IMPORT (
    at INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, statements INTEGER,
    changes INTEGER, rows_read INTEGER, duration_ms INTEGER, size INTEGER, unchecked TEXT)";

/// Whether the database had more imports than it remembers. If not, one that it does not
/// know has left nothing in it.
pub fn has_forgotten(db: &Connection) -> rusqlite::Result<bool> {
    let exists = "SELECT 1 FROM sqlite_schema WHERE name = '_cf_IMPORT'";
    if db.query_row(exists, [], |_| Ok(())).optional()?.is_none() {
        return Ok(false);
    }
    let sql = "SELECT coalesce(max(at), 0) > ? FROM _cf_IMPORT";
    db.query_row(sql, [KEPT as i64], |row| row.get(0))
}

/// The import of this id, if it is in the database.
pub fn done(db: &Connection, id: &str) -> rusqlite::Result<Option<Loaded>> {
    let exists = "SELECT 1 FROM sqlite_schema WHERE name = '_cf_IMPORT'";
    if db.query_row(exists, [], |_| Ok(())).optional()?.is_none() {
        return Ok(None);
    }
    let sql = "SELECT statements, changes, rows_read, duration_ms, size, unchecked \
               FROM _cf_IMPORT WHERE id = ?";
    db.query_row(sql, [id], |row| {
        Ok(Loaded {
            statements: row.get(0)?,
            changes: row.get(1)?,
            rows_read: row.get(2)?,
            duration_ms: row.get(3)?,
            size: row.get(4)?,
            unchecked: serde_json::from_str(&row.get::<_, String>(5)?).unwrap_or_default(),
        })
    })
    .optional()
}

fn run(
    db: &Connection,
    pieces: impl IntoIterator<Item = Result<Vec<u8>, String>>,
    limits: &Limits,
) -> Result<(u64, u64), Error> {
    let running = &limits.running;
    let mut statements = Statements::new(STATEMENT_BYTES);
    let (mut number, mut rows_read) = (0, 0);
    let mut each = |sql: &str, line: u64| {
        number += 1;
        running.statements.store(number, Ordering::Relaxed);
        limits.check()?;
        rows_read += statement(db, sql).map_err(|why| Error::Statement { number, line, why })?;
        Ok::<_, Error>(())
    };
    for piece in pieces {
        let piece = piece.map_err(Error::Cut)?;
        limits.check()?;
        statements.push(&piece, &mut each)?;
        running
            .bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
    }
    limits.check()?;
    statements.finish(&mut each)?;
    Ok((number, rows_read))
}

/// Run it, and say how many rows it read, as `d1_rows_read` in `storage.rs` counts them.
fn statement(db: &Connection, sql: &str) -> Result<u64, String> {
    let run = || {
        let mut statement = db.prepare(sql)?;
        let mut rows = statement.raw_query();
        let mut answered = 0;
        while rows.next()?.is_some() {
            answered += 1;
        }
        drop(rows);
        let steps = statement.get_status(rusqlite::StatementStatus::FullscanStep) as u64;
        Ok(answered.max(steps + u64::from(steps > 0)))
    };
    // Without this the authorizer takes it for SQL of celld, which may touch the tables
    // of celld.
    let ran: rusqlite::Result<u64> = crate::storage::as_user_sql(run);
    ran.map_err(|error| match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::AuthorizationForStatementDenied) => {
            format!("{error}: an import is one transaction, and some statements are not allowed")
        }
        _ if is_foreign_key(&error) => format!(
            "{error}: if the row that it refers to comes later, begin the file with \
             PRAGMA defer_foreign_keys=TRUE"
        ),
        _ => error.to_string(),
    })
}

fn is_foreign_key(error: &rusqlite::Error) -> bool {
    let error = error.sqlite_error();
    error.is_some_and(|error| error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
}

type Pieces = Vec<Result<Vec<u8>, String>>;

/// Read to the end of the first statement, and say whether it is
/// `PRAGMA foreign_keys=OFF`. SQLite takes that only before a transaction begins.
fn beginning(pieces: &mut impl Iterator<Item = Result<Vec<u8>, String>>) -> (Pieces, bool) {
    let mut statements = Statements::new(STATEMENT_BYTES);
    let (mut read, mut bytes) = (Vec::new(), 0);
    // A file can begin with long comments. One that does is not the dump of a tool.
    while bytes < 4 * STATEMENT_BYTES {
        let Some(piece) = pieces.next() else {
            break;
        };
        let mut first = None;
        if let Ok(piece) = &piece {
            bytes += piece.len();
            // An error shows again when the file runs.
            let _ = statements.push::<Broken>(piece, |sql, _| {
                first.get_or_insert_with(|| turns_foreign_keys_off(sql));
                Ok(())
            });
        }
        let over = piece.is_err();
        read.push(piece);
        if first.is_some() || over {
            return (read, first.unwrap_or(false));
        }
    }
    (read, false)
}

fn turns_foreign_keys_off(sql: &str) -> bool {
    let words = sql
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|word| !word.is_empty());
    let words: Vec<_> = words.map(str::to_ascii_lowercase).collect();
    let words: Vec<_> = words.iter().map(String::as_str).collect();
    matches!(
        words[..],
        ["pragma", "foreign_keys", "off" | "0" | "false" | "no"]
    )
}

/// A row that refers to nothing: its table, its rowid, and the table that it refers to.
type BrokenRow = (String, Option<i64>, String);

/// Rows that refer to nothing now, as many as are worth a look.
fn broken_references(db: &Connection) -> rusqlite::Result<Vec<BrokenRow>> {
    let sql = "SELECT \"table\", rowid, parent FROM pragma_foreign_key_check LIMIT 1000";
    let mut rows = db.prepare(sql)?;
    let rows = rows.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    rows.collect()
}

/// The first of these rows that is not broken in the database as it is again.
fn first_new(db: &Connection, broken: Vec<BrokenRow>) -> rusqlite::Result<String> {
    let mut known = db.prepare(
        "SELECT 1 FROM pragma_foreign_key_check(?1) WHERE rowid IS ?2 AND parent = ?3 LIMIT 1",
    )?;
    for (child, row, parent) in broken {
        // The table can be one of the file, which is gone.
        let before = known.exists((&child, row, &parent)).unwrap_or(false);
        if !before {
            let row = row.map_or(String::new(), |row| format!(" {row}"));
            return Ok(format!("row{row} of {child} refers to nothing in {parent}"));
        }
    }
    Ok("a row refers to nothing at the end of the file".into())
}

/// The tables with a foreign key.
fn children(db: &Connection) -> rusqlite::Result<Vec<String>> {
    let sql = "SELECT DISTINCT s.name FROM sqlite_schema AS s, pragma_foreign_key_list(s.name) \
               WHERE s.type = 'table' ORDER BY s.name";
    let mut children = db.prepare(sql)?;
    let children = children.query_map([], |row| row.get(0))?;
    children.collect()
}

/// Keep the rows that refer to nothing already. There can be many, so they go to a
/// temporary table, which is on the disk. A key that SQLite cannot check has no row there.
fn note_broken_references(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch(
        "CREATE TEMP TABLE _cf_broken (child, line, parent, n);
         CREATE TEMP TABLE _cf_unchecked (child, why);",
    )?;
    for child in children(db)? {
        let noted = db.execute(
            "INSERT INTO temp._cf_broken SELECT ?1, rowid, parent, count(*) \
             FROM pragma_foreign_key_check(?1) GROUP BY rowid, parent",
            [&child],
        );
        if let Err(error) = noted {
            unless_interrupted(&error)?;
            let sql = "INSERT INTO temp._cf_unchecked VALUES (?, ?)";
            db.execute(sql, (&child, error.to_string()))?;
        }
    }
    db.execute_batch("CREATE INDEX temp._cf_broken_rows ON _cf_broken (child, line, parent)")
}

fn unless_interrupted(error: &rusqlite::Error) -> rusqlite::Result<()> {
    match error.sqlite_error() {
        Some(error) if error.code == rusqlite::ErrorCode::OperationInterrupted => {
            Err(rusqlite::Error::SqliteFailure(*error, None))
        }
        _ => Ok(()),
    }
}

/// How many tables an answer names that could not be checked.
const UNCHECKED: usize = 100;

/// An error for the first row that refers to nothing since [`note_broken_references`]. A
/// table without rowids has no name for a row, so there the number of them counts.
///
/// SQLite cannot check a key whose parent has no unique index for it. It lets such a table
/// be, and fails only when a statement uses the key, so the file is in and these are named.
fn new_unchecked_tables(db: &Connection) -> Result<Vec<String>, Error> {
    let mut unchecked = Vec::new();
    for child in children(db)? {
        let found = db
            .query_row(
                "SELECT c.rowid, c.parent FROM (SELECT rowid, parent, count(*) AS n \
                 FROM pragma_foreign_key_check(?1) GROUP BY rowid, parent) AS c \
                 WHERE c.n > coalesce((SELECT b.n FROM temp._cf_broken AS b \
                   WHERE b.child = ?1 AND b.line IS c.rowid AND b.parent = c.parent), 0) \
                 LIMIT 1",
                [&child],
                |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, String>(1)?)),
            )
            .optional();
        match found {
            Ok(None) => {}
            Ok(Some((row, parent))) => {
                let row = row.map_or(String::new(), |row| format!(" {row}"));
                let why = format!("row{row} of {child} refers to nothing in {parent}");
                return Err(Error::ForeignKey(why));
            }
            Err(error) => {
                unless_interrupted(&error)?;
                let known = "SELECT 1 FROM temp._cf_unchecked WHERE child = ? AND why = ?";
                let why = error.to_string();
                let known = db.query_row(known, (&child, &why), |_| Ok(())).optional()?;
                if known.is_none() && unchecked.len() < UNCHECKED {
                    unchecked.push(format!("{child}: {why}"));
                }
            }
        }
    }
    Ok(unchecked)
}

/// The databases that an import has closed on this node.
static CLOSED: Mutex<Option<HashMap<String, Arc<Running>>>> = Mutex::new(None);
/// Their number, so that a statement of the application needs no lock.
static CLOSED_NOW: AtomicUsize = AtomicUsize::new(0);

/// An import holds the memory of a large transaction, so a node runs one.
pub const IMPORTS: usize = 1;

/// The database is closed to the application until this is dropped.
pub struct Closed {
    cell: String,
    pub running: Arc<Running>,
}

impl Closed {
    /// Close a database for the import `id`, or say what is in the way.
    pub fn begin(cell: &str, id: &str) -> Result<Self, &'static str> {
        let mut closed = CLOSED.lock().unwrap();
        let closed = closed.get_or_insert_default();
        if closed.contains_key(cell) {
            return Err("an import into this database is already running");
        }
        if closed.len() >= IMPORTS {
            return Err("this node already runs an import into another database");
        }
        let running = Arc::new(Running {
            id: id.to_owned(),
            ..Default::default()
        });
        closed.insert(cell.to_owned(), running.clone());
        CLOSED_NOW.store(closed.len(), Ordering::SeqCst);
        Ok(Self {
            cell: cell.to_owned(),
            running,
        })
    }
}

impl Drop for Closed {
    fn drop(&mut self) {
        let mut closed = CLOSED.lock().unwrap();
        let closed = closed.get_or_insert_default();
        closed.remove(&self.cell);
        CLOSED_NOW.store(closed.len(), Ordering::SeqCst);
    }
}

pub fn running(cell: &str) -> Option<Arc<Running>> {
    CLOSED.lock().unwrap().as_ref()?.get(cell).cloned()
}

/// What a statement of the application gets while its database is closed.
pub fn closed_to_application(cell: &str) -> Option<&'static str> {
    if CLOSED_NOW.load(Ordering::SeqCst) == 0 {
        return None;
    }
    // Cloudflare documents no text. This is what people report of its D1.
    running(cell).map(|_| "Currently processing a long-running import.")
}

/// Why the last imports failed, by cell and id. The database itself says which are done.
static FAILED: Mutex<VecDeque<(String, String, String)>> = Mutex::new(VecDeque::new());

pub fn remember_failure(cell: &str, id: &str, why: &str) {
    let mut failed = FAILED.lock().unwrap();
    failed.push_front((cell.to_owned(), id.to_owned(), why.to_owned()));
    failed.truncate(KEPT);
}

pub fn failure(cell: &str, id: &str) -> Option<String> {
    let failed = FAILED.lock().unwrap();
    let mut failed = failed.iter();
    let found = failed.find(|(of, known, _)| of == cell && known == id);
    found.map(|(_, _, why)| why.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty() -> (tempfile::TempDir, Connection) {
        let directory = tempfile::tempdir().unwrap();
        let db = Connection::open(directory.path().join("cell.db")).unwrap();
        crate::storage::guard_engine(&db, true).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode = WAL; CREATE TABLE before (x); INSERT INTO before VALUES (1)",
        )
        .unwrap();
        (directory, db)
    }

    fn pieces(sql: &str, bytes: usize) -> Vec<Result<Vec<u8>, String>> {
        let chunks = sql.as_bytes().chunks(bytes);
        chunks.map(|chunk| Ok(chunk.to_vec())).collect()
    }

    fn limits(id: &str) -> Limits {
        let id = id.to_owned();
        let running = Running {
            id,
            ..Default::default()
        };
        let mut limits = Limits::start(&std::env::temp_dir().join("x"), running.into()).unwrap();
        limits.spare = 0;
        limits
    }

    fn import(db: &mut Connection, pieces: Vec<Result<Vec<u8>, String>>) -> Result<Loaded, Error> {
        load(db, pieces, limits("one"))
    }

    fn tables(db: &Connection) -> Vec<String> {
        let sql = "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT GLOB '_cf_*' AND name NOT GLOB 'sqlite_*' ORDER BY name";
        let mut names = db.prepare(sql).unwrap();
        let names = names.query_map([], |row| row.get(0)).unwrap();
        names.map(Result::unwrap).collect()
    }

    /// The child comes before its parent, and a trigger has semicolons of its own.
    #[test]
    fn a_file_comes_in_whole_whatever_its_pieces() {
        let sql = "PRAGMA foreign_keys=OFF;\n-- a comment\n\
            CREATE TABLE child (id INTEGER PRIMARY KEY, p REFERENCES parent(id));\n\
            INSERT INTO child VALUES (1, 7);\n\
            CREATE TABLE parent (id INTEGER PRIMARY KEY, t TEXT);\n\
            CREATE TRIGGER t AFTER INSERT ON parent BEGIN UPDATE before SET x = 2; DELETE FROM child WHERE id = 9; END;\n\
            INSERT INTO parent VALUES (7, 'a;b')";
        for bytes in [1, 7, sql.len()] {
            let (_directory, mut db) = empty();
            let loaded = import(&mut db, pieces(sql, bytes)).unwrap();
            assert_eq!(loaded.statements, 6);
            assert_eq!(tables(&db), ["before", "child", "parent"]);
            let x: i64 = db
                .query_row("SELECT x FROM before", [], |row| row.get(0))
                .unwrap();
            assert_eq!(x, 2);
        }
    }

    /// Whatever ends an import, nothing of it stays, and the error says where it was.
    #[test]
    fn an_import_that_fails_leaves_nothing() {
        let good = "CREATE TABLE new (x);\nDELETE FROM before;\n";
        for (rest, said) in [
            ("INSERT INTO nowhere VALUES (1);", "statement 3 at line 3: no such table: nowhere"),
            ("COMMIT;", "statement 3 at line 3: not authorized"),
            ("BEGIN;", "statement 3 at line 3: not authorized"),
            ("SAVEPOINT a;", "statement 3 at line 3: not authorized"),
            // The dump of the sqlite3 tool has them, and the end of one with an error.
            ("BEGIN TRANSACTION; COMMIT;", "statement 3 at line 3: not authorized"),
            ("ROLLBACK; -- due to errors", "statement 3 at line 3: not authorized"),
            ("ATTACH 'other.db' AS other;", "statement 3 at line 3: "),
            ("VACUUM;", "statement 3 at line 3: "),
            ("PRAGMA writable_schema = ON;", "statement 3 at line 3: not authorized"),
            ("SELECT 'open", "statement 3 at line 3: unrecognized token"),
            (
                "PRAGMA defer_foreign_keys = ON; CREATE TABLE p (id PRIMARY KEY); CREATE TABLE c (p REFERENCES p); INSERT INTO c VALUES (5);",
                "FOREIGN KEY constraint failed: row 1 of c refers to nothing in p",
            ),
        ] {
            let (_directory, mut db) = empty();
            let error = import(&mut db, pieces(&format!("{good}{rest}"), 16)).unwrap_err();
            assert!(error.to_string().starts_with(said), "{rest}: {error}");
            assert_eq!(tables(&db), ["before"], "{rest}");
            let rows: i64 = db.query_row("SELECT count(*) FROM before", [], |row| row.get(0)).unwrap();
            assert_eq!(rows, 1, "{rest}");
            assert!(db.is_autocommit());
        }
    }

    /// The tables of celld are closed to a file, to read, to write and to replace.
    #[test]
    fn a_file_cannot_touch_the_tables_of_celld() {
        for sql in [
            "INSERT INTO _cf_KV VALUES ('a', 'b')",
            "UPDATE _litestream_seq SET seq = 9",
            "DROP TABLE _cf_KV",
            "CREATE TABLE _cf_new (x)",
            "CREATE TABLE copy AS SELECT * FROM _cf_KV",
            "CREATE TRIGGER t AFTER INSERT ON before BEGIN DELETE FROM _cf_KV; END; INSERT INTO before VALUES (2)",
        ] {
            let (_directory, mut db) = empty();
            db.execute_batch(
                "CREATE TABLE _cf_KV (k, v); CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER)",
            )
            .unwrap();
            let error = import(&mut db, pieces(sql, 100)).expect_err(sql).to_string();
            assert!(error.contains("not authorized") || error.contains("prohibited"), "{sql}: {error}");
        }
    }

    /// Values at the limits of SQLite, names with quotes, and an empty file.
    #[test]
    fn odd_names_and_values_come_in_as_they_are() {
        let (_directory, mut db) = empty();
        let file = r#"CREATE TABLE "a ""b"";" ("c d", [e;f], `g``h`);
            INSERT INTO "a ""b"";" VALUES (9007199254740993, -9223372036854775808, 1.0),
                (9e999, X'', ''), ('it''s; "x"', X'00ff', 'a' || char(0) || 'b'), (NULL, 0.1, 'ряд');"#;
        import(&mut db, pieces(file, 5)).unwrap();
        let sql = r#"SELECT group_concat(quote("c d") || ' ' || quote([e;f]) || ' ' || hex(`g``h`), '|') FROM "a ""b"";""#;
        let all: String = db.query_row(sql, [], |row| row.get(0)).unwrap();
        assert_eq!(
            all,
            "9007199254740993 -9223372036854775808 312E30|9.0e+999 X'' |\
             'it''s; \"x\"' X'00FF' 610062|NULL 0.1 D180D18FD0B4"
        );
        for nothing in ["", " \n", "-- a comment"] {
            let (_directory, mut db) = empty();
            assert_eq!(import(&mut db, pieces(nothing, 9)).unwrap().statements, 0);
        }
    }

    /// An index for the search over a table, and vectors, with the statements of an export.
    #[test]
    fn search_tables_come_in() {
        let (_directory, mut db) = empty();
        let file = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body);
            INSERT INTO notes VALUES (10, 'red apple'), (20, 'green pear');
            CREATE VIRTUAL TABLE find USING fts5(body, content='notes', content_rowid='id');
            INSERT INTO find(find) VALUES ('rebuild');
            CREATE VIRTUAL TABLE near USING vec0(e float[2]);
            INSERT INTO near (rowid, e) VALUES (5, '[1,2]');";
        import(&mut db, pieces(file, 11)).unwrap();
        let found =
            "SELECT (SELECT rowid FROM find WHERE find MATCH 'pear') + (SELECT rowid FROM near)";
        let found: i64 = db.query_row(found, [], |row| row.get(0)).unwrap();
        assert_eq!(found, 25);
    }

    /// A statement over the limit is refused, and one of just the limit is not.
    #[test]
    fn a_statement_has_the_limit_of_an_application() {
        for (over, runs) in [(0, true), (1, false)] {
            let (_directory, mut db) = empty();
            let (begin, end) = ("INSERT INTO before VALUES ('", "');");
            let fill = STATEMENT_BYTES - begin.len() - end.len() + over;
            let file = format!("{begin}{}{end}", "x".repeat(fill));
            assert_eq!(import(&mut db, pieces(&file, 4096)).is_ok(), runs, "{over}");
        }
    }

    #[test]
    fn a_file_that_is_cut_leaves_nothing() {
        let (_directory, mut db) = empty();
        let mut cut = pieces("CREATE TABLE new (x);", 100);
        cut.push(Err("gone".into()));
        let error = import(&mut db, cut).unwrap_err();
        assert!(matches!(error, Error::Cut(_)), "{error}");
        assert_eq!(tables(&db), ["before"]);
    }

    /// What was broken before stays the business of the application.
    #[test]
    fn only_the_references_that_the_file_breaks_count() {
        let broken = "CREATE TABLE p (id PRIMARY KEY); CREATE TABLE c (p REFERENCES p);
            CREATE TABLE w (k PRIMARY KEY, p REFERENCES p) WITHOUT ROWID;
            CREATE TABLE odd (x); CREATE TABLE unchecked (x REFERENCES odd(x));
            INSERT INTO unchecked VALUES (1);
            INSERT INTO c VALUES (5), (6); INSERT INTO w VALUES (1, 5);";
        for (sql, said) in [
            ("INSERT INTO p VALUES (6); INSERT INTO c VALUES (6)", None),
            (
                "INSERT INTO c VALUES (7)",
                Some("row 3 of c refers to nothing in p"),
            ),
            (
                "INSERT INTO w VALUES (2, 5)",
                Some("row of w refers to nothing in p"),
            ),
            ("DELETE FROM w; INSERT INTO w VALUES (3, 9)", None),
            // A table that cannot be checked hides no row of another one.
            (
                "CREATE TABLE a (x REFERENCES odd(x)); INSERT INTO a VALUES (1); INSERT INTO c VALUES (7)",
                Some("row 3 of c refers to nothing in p"),
            ),
        ] {
            let (_directory, mut db) = empty();
            db.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
            db.execute_batch(broken).unwrap();
            let sql = format!("PRAGMA foreign_keys=OFF; {sql}");
            let error = import(&mut db, pieces(&sql, 100))
                .err()
                .map(|error| error.to_string());
            match said {
                Some(said) => assert!(error.as_ref().unwrap().contains(said), "{sql}: {error:?}"),
                None => assert_eq!(error, None, "{sql}"),
            }
        }
    }

    /// SQLite lets such a table be, and so does the import. The answer names those of the
    /// file, now and when it is asked for later.
    #[test]
    fn a_key_that_cannot_be_checked_is_named() {
        let (_directory, mut db) = empty();
        db.execute_batch(
            "CREATE TABLE odd (x); CREATE TABLE old (x REFERENCES odd(x));
             PRAGMA foreign_keys = OFF; INSERT INTO old VALUES (1)",
        )
        .unwrap();
        let file = "PRAGMA foreign_keys=OFF; CREATE TABLE more (x REFERENCES odd(x));
            INSERT INTO more VALUES (1)";
        let loaded = import(&mut db, pieces(file, 100)).unwrap();
        assert_eq!(loaded.unchecked.len(), 1, "{loaded:?}");
        assert!(
            loaded.unchecked[0].starts_with("more: foreign key mismatch"),
            "{loaded:?}"
        );
        assert_eq!(tables(&db), ["before", "more", "odd", "old"]);
        assert_eq!(done(&db, "one").unwrap(), Some(loaded));
    }

    /// The outcome is there when the rows are, and only then.
    #[test]
    fn the_database_knows_which_imports_it_has() {
        let (_directory, mut db) = empty();
        assert_eq!(done(&db, "one").unwrap(), None);
        import(&mut db, pieces("INSERT INTO nowhere VALUES (1)", 9)).unwrap_err();
        assert_eq!(done(&db, "one").unwrap(), None);
        let loaded = import(&mut db, pieces("INSERT INTO before VALUES (2), (3)", 9)).unwrap();
        assert_eq!((loaded.statements, loaded.changes), (1, 2));
        assert_eq!(done(&db, "one").unwrap(), Some(loaded));
        let (directory, mut db) = empty();
        assert!(!has_forgotten(&db).unwrap());
        for n in 0..20 {
            db = Connection::open(directory.path().join("cell.db")).unwrap();
            load(&mut db, pieces("SELECT 1", 9), limits(&n.to_string())).unwrap();
            assert_eq!(has_forgotten(&db).unwrap(), n >= KEPT, "{n}");
        }
        assert_eq!(done(&db, "3").unwrap(), None);
        assert!(done(&db, "4").unwrap().is_some() && done(&db, "19").unwrap().is_some());
    }

    /// A full scan counts the rows that it steps over, also those that it does not give out.
    #[test]
    fn an_import_says_how_many_rows_it_read_and_wrote() {
        let (_directory, mut db) = empty();
        let file = "CREATE TABLE t (x); INSERT INTO t VALUES (1), (2), (3), (4);
            SELECT * FROM t WHERE x > 3; UPDATE t SET x = x + 1; DELETE FROM t WHERE x = 5;";
        let loaded = import(&mut db, pieces(file, 7)).unwrap();
        assert_eq!((loaded.changes, loaded.rows_read), (4 + 4 + 1, 4 + 4 + 4));
        assert_eq!(done(&db, "one").unwrap(), Some(loaded));
    }

    /// Each limit ends a file between two statements and within one, and says which it was.
    #[test]
    fn a_limit_ends_the_import_and_undoes_it() {
        let long = "DELETE FROM before; WITH RECURSIVE n(i) AS \
            (SELECT 1 UNION ALL SELECT i + 1 FROM n) INSERT INTO before SELECT i FROM n";
        type Reach = fn(&mut Limits);
        let cases: [(Reach, &str); 3] = [
            (
                |limits| limits.longest = Duration::ZERO,
                "CELLD_DATA_IMPORT_TIMEOUT_S",
            ),
            (|limits| limits.spare = u64::MAX, "no room"),
            (
                |limits| limits.running.ended.store(true, Ordering::SeqCst),
                "gave the import up",
            ),
        ];
        for (reach, said) in cases {
            let (_directory, mut db) = empty();
            let mut limits = limits("one");
            reach(&mut limits);
            let error = load(&mut db, pieces(long, 1000), limits).unwrap_err();
            assert!(error.to_string().contains(said), "{error}");
        }
        let (_directory, mut db) = empty();
        let mut within = limits("one");
        within.longest = Duration::from_millis(300);
        let error = load(&mut db, pieces(long, 1000), within).unwrap_err();
        assert!(matches!(&error, Error::Ended(_)), "{error}");
        let rows: i64 = db
            .query_row("SELECT sum(x) FROM before", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1);
    }

    #[test]
    fn one_database_is_closed_at_a_time_and_only_for_its_import() {
        let closed = Closed::begin("import-test:a", "1").unwrap();
        assert!(closed_to_application("import-test:a").is_some());
        assert!(closed_to_application("import-test:b").is_none());
        assert!(Closed::begin("import-test:a", "2").is_err());
        assert!(Closed::begin("import-test:b", "2").is_err());
        drop(closed);
        assert!(closed_to_application("import-test:a").is_none());
        drop(Closed::begin("import-test:b", "2").unwrap());
    }

    /// What the keys of a database do with a file, for each way that it can begin. The
    /// second column is what Cloudflare documents, and SQLite does.
    #[test]
    fn foreign_keys_act_as_the_file_asks() {
        let before = "CREATE TABLE p (id INTEGER PRIMARY KEY, t);
            CREATE TABLE cascades (p REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE);
            CREATE TABLE nulls (p REFERENCES p(id) ON DELETE SET NULL);
            INSERT INTO p VALUES (1, 'a'), (2, 'b');
            INSERT INTO cascades VALUES (1); INSERT INTO nulls VALUES (1);";
        let replace = "INSERT OR REPLACE INTO p VALUES (1, 'new')";
        let later = "INSERT INTO nulls VALUES (9); INSERT INTO p VALUES (9, 'c')";
        let table = "CREATE TABLE early (l REFERENCES late(id)); INSERT INTO early VALUES (1);
            CREATE TABLE late (id INTEGER PRIMARY KEY); INSERT INTO late VALUES (1)";
        let (defer, off) = (
            "PRAGMA defer_foreign_keys=TRUE;",
            "PRAGMA foreign_keys=OFF;",
        );
        let fails = |why: &'static str| Err(why);
        for (begin, sql, end) in [
            ("", replace, Ok("- null")),
            (defer, replace, Ok("- null")),
            (off, replace, Ok("1 1")),
            ("", "DELETE FROM p WHERE id = 1", Ok("- null")),
            (defer, "DELETE FROM p WHERE id = 1", Ok("- null")),
            (
                off,
                "DELETE FROM p WHERE id = 1",
                fails("row 1 of cascades"),
            ),
            (
                "",
                "UPDATE p SET id = 5 WHERE id = 1; UPDATE nulls SET p = 2",
                fails("constraint"),
            ),
            (
                "",
                "DELETE FROM nulls; UPDATE p SET id = 5 WHERE id = 1",
                Ok("5 "),
            ),
            (
                "",
                later,
                fails("begin the file with PRAGMA defer_foreign_keys"),
            ),
            (defer, later, Ok("1 1,9")),
            (off, later, Ok("1 1,9")),
            (defer, table, fails("no such table: main.late")),
            (off, table, Ok("1 1")),
            (
                defer,
                "INSERT INTO nulls VALUES (8)",
                fails("row 2 of nulls refers to nothing in p"),
            ),
            // SQLite forgets what it put off when the file ends the check itself.
            (
                defer,
                "INSERT INTO nulls VALUES (8); PRAGMA defer_foreign_keys=OFF",
                Ok("1 1,8"),
            ),
        ] {
            let (_directory, mut db) = empty();
            db.execute_batch(before).unwrap();
            // The comment is no statement, and the first piece ends within the pragma.
            let file = format!("-- a file\n{begin}{sql}");
            let ran = import(&mut db, pieces(&file, 17)).map_err(|error| error.to_string());
            let at = format!("{begin} {sql}: {ran:?}");
            match end {
                Ok(end) => {
                    assert!(ran.is_ok(), "{at}");
                    let rows =
                        "SELECT coalesce((SELECT group_concat(p) FROM cascades), '-') || ' ' ||
                        coalesce((SELECT group_concat(coalesce(p, 'null')) FROM nulls), '')";
                    let rows: String = db.query_row(rows, [], |row| row.get(0)).unwrap();
                    assert_eq!(rows, end, "{at}");
                }
                Err(why) => assert!(ran.unwrap_err().contains(why), "{at}"),
            }
        }
    }

    /// A deferred check names a row of the file, and not one that was broken before.
    #[test]
    fn a_deferred_check_names_the_row_of_the_file() {
        let (_directory, mut db) = empty();
        db.execute_batch(
            "PRAGMA foreign_keys = OFF; CREATE TABLE p (id INTEGER PRIMARY KEY);
             CREATE TABLE c (p REFERENCES p(id)); INSERT INTO c VALUES (5), (6);",
        )
        .unwrap();
        let file = "PRAGMA defer_foreign_keys=ON; INSERT INTO c VALUES (7)";
        let error = import(&mut db, pieces(file, 100)).unwrap_err().to_string();
        assert!(
            error.contains("row 3 of c refers to nothing in p"),
            "{error}"
        );
    }
}
