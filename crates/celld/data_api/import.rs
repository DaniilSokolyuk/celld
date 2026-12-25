// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An SQL file goes into a database as one transaction: all of it, or nothing.
//!
//! The file is read as it arrives, one statement at a time. Its statements have the
//! guards of the statements of the application. Foreign keys are off meanwhile, as in the
//! dumps of SQLite, and are checked at the end: a table can come before the one that it
//! refers to, which SQLite refuses otherwise, also with `PRAGMA defer_foreign_keys`.
//! Rows that referred to nothing before the file do not count.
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
    /// Rows that the statements inserted, updated or deleted.
    pub changes: u64,
    /// The size of the database after it, in bytes.
    pub size: u64,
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

/// When an import has to end before the file does.
pub struct Limits {
    running: Arc<Running>,
    directory: PathBuf,
    wal: PathBuf,
    wal_before: u64,
    began: Instant,
    longest: Duration,
    /// Free bytes that stay for the other cells.
    spare: u64,
    disk_seen_ms: AtomicU64,
}

impl Limits {
    pub fn start(database: &Path, running: Arc<Running>) -> anyhow::Result<Self> {
        let seconds: u64 = crate::env_vars::positive_or("CELLD_DATA_IMPORT_TIMEOUT_S", 3600)?;
        let mut wal = database.as_os_str().to_owned();
        wal.push("-wal");
        let wal = PathBuf::from(wal);
        Ok(Self {
            running,
            directory: database.parent().unwrap_or(Path::new("/")).to_owned(),
            wal_before: std::fs::metadata(&wal).map_or(0, |file| file.len()),
            wal,
            began: Instant::now(),
            longest: Duration::from_secs(seconds),
            spare: crate::node_log::scratch::FREE_BYTES,
            disk_seen_ms: AtomicU64::new(0),
        })
    }

    fn reached(&self) -> Option<String> {
        let took = self.began.elapsed();
        if self.running.ended.load(Ordering::SeqCst) || crate::statement_limit::stops() {
            return Some("the node gave the import up, because it stops or the cell leaves".into());
        }
        if took >= self.longest {
            return Some("it took longer than CELLD_DATA_IMPORT_TIMEOUT_S".into());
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
    let limits = Arc::new(limits);
    let asked = limits.clone();
    db.progress_handler(10_000, Some(move || asked.reached().is_some()))?;
    let loaded = transact(db, pieces, &limits);
    db.authorizer(None::<NoGuard>)?;
    db.progress_handler(0, None::<fn() -> bool>)?;
    if !db.is_autocommit() {
        db.execute_batch("ROLLBACK")?;
    }
    // SQLite says no more than that it was interrupted.
    loaded.map_err(|error| match (&error, limits.reached()) {
        (Error::Statement { .. } | Error::Database(_), Some(why)) => Error::Ended(why),
        _ => error,
    })
}

fn transact(
    db: &mut Connection,
    pieces: impl IntoIterator<Item = Result<Vec<u8>, String>>,
    limits: &Limits,
) -> Result<Loaded, Error> {
    db.execute_batch("PRAGMA foreign_keys = OFF; BEGIN IMMEDIATE")?;
    let mut phase = Instant::now();
    let mut took = || {
        std::mem::replace(&mut phase, Instant::now())
            .elapsed()
            .as_millis() as u64
    };
    note_broken_references(db)?;
    let check_before_ms = took();
    let before = db.total_changes();
    crate::storage::guard_sql(db).map_err(|error| Error::Ended(format!("{error:#}")))?;
    let statements = run(db, pieces, limits)?;
    // What follows is of celld.
    db.authorizer(None::<NoGuard>)?;
    let changes = db.total_changes() - before;
    let file_ms = took();
    if let Some(broken) = new_broken_reference(db)? {
        return Err(Error::ForeignKey(broken));
    }
    let check_ms = took();
    db.execute_batch(OUTCOMES)?;
    let size = "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size";
    let size = db.query_row(size, [], |row| row.get(0))?;
    db.execute(
        "INSERT INTO _cf_IMPORT (id, statements, changes, size) VALUES (?, ?, ?, ?)",
        (&limits.running.id, statements, changes, size),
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
    Ok(Loaded {
        statements,
        changes,
        size,
    })
}

/// How many outcomes are kept, for a control plane that asks late.
const KEPT: usize = 16;

const OUTCOMES: &str = "CREATE TABLE IF NOT EXISTS _cf_IMPORT (
    at INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, statements INTEGER,
    changes INTEGER, size INTEGER)";

/// The import of this id, if it is in the database.
pub fn done(db: &Connection, id: &str) -> rusqlite::Result<Option<Loaded>> {
    let exists = "SELECT 1 FROM sqlite_schema WHERE name = '_cf_IMPORT'";
    if db.query_row(exists, [], |_| Ok(())).optional()?.is_none() {
        return Ok(None);
    }
    let sql = "SELECT statements, changes, size FROM _cf_IMPORT WHERE id = ?";
    db.query_row(sql, [id], |row| {
        Ok(Loaded {
            statements: row.get(0)?,
            changes: row.get(1)?,
            size: row.get(2)?,
        })
    })
    .optional()
}

fn run(
    db: &Connection,
    pieces: impl IntoIterator<Item = Result<Vec<u8>, String>>,
    limits: &Limits,
) -> Result<u64, Error> {
    let running = &limits.running;
    let mut statements = Statements::new(STATEMENT_BYTES);
    let mut number = 0;
    let mut each = |sql: &str, line: u64| {
        number += 1;
        running.statements.store(number, Ordering::Relaxed);
        limits.check()?;
        statement(db, sql).map_err(|why| Error::Statement { number, line, why })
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
    Ok(number)
}

fn statement(db: &Connection, sql: &str) -> Result<(), String> {
    if decides_on_foreign_keys(sql) {
        return Ok(());
    }
    let run = || {
        let mut statement = db.prepare(sql)?;
        let mut rows = statement.raw_query();
        while rows.next()?.is_some() {}
        Ok(())
    };
    // Without this the authorizer takes it for SQL of celld, which may touch the tables
    // of celld.
    let ran: rusqlite::Result<()> = crate::storage::as_user_sql(run);
    ran.map_err(|error| match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::AuthorizationForStatementDenied) => {
            format!("{error}: an import is one transaction, and some statements are not allowed")
        }
        _ => error.to_string(),
    })
}

/// `PRAGMA foreign_keys` and `PRAGMA defer_foreign_keys`: each export begins with one,
/// and the import has decided.
fn decides_on_foreign_keys(sql: &str) -> bool {
    let mut words = sql
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|word| !word.is_empty());
    let pragma = words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("pragma"));
    let what = words.next().unwrap_or_default();
    pragma
        && ["foreign_keys", "defer_foreign_keys"]
            .iter()
            .any(|name| what.eq_ignore_ascii_case(name))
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

/// The first row that refers to nothing since [`note_broken_references`]. A table without
/// rowids has no name for a row, so there the number of them counts.
fn new_broken_reference(db: &Connection) -> Result<Option<String>, Error> {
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
                return Ok(Some(why));
            }
            Err(error) => {
                unless_interrupted(&error)?;
                let known = "SELECT 1 FROM temp._cf_unchecked WHERE child = ? AND why = ?";
                let why = error.to_string();
                let known = db.query_row(known, (&child, &why), |_| Ok(())).optional()?;
                if known.is_none() {
                    return Ok(Some(format!("{child}: {why}")));
                }
            }
        }
    }
    Ok(None)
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
pub(crate) fn closed_to_application(cell: &str) -> Option<&'static str> {
    if CLOSED_NOW.load(Ordering::SeqCst) == 0 {
        return None;
    }
    running(cell).map(|_| "an import into this database is running, try again later")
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
            ("ATTACH 'other.db' AS other;", "statement 3 at line 3: "),
            ("VACUUM;", "statement 3 at line 3: "),
            ("PRAGMA writable_schema = ON;", "statement 3 at line 3: not authorized"),
            ("SELECT 'open", "statement 3 at line 3: unrecognized token"),
            (
                "CREATE TABLE p (id PRIMARY KEY); CREATE TABLE c (p REFERENCES p); INSERT INTO c VALUES (5);",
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
            (
                "CREATE TABLE more (x REFERENCES odd(x)); INSERT INTO more VALUES (1)",
                Some("more: foreign key mismatch"),
            ),
        ] {
            let (_directory, mut db) = empty();
            db.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
            db.execute_batch(broken).unwrap();
            let error = import(&mut db, pieces(sql, 100))
                .err()
                .map(|error| error.to_string());
            match said {
                Some(said) => assert!(error.as_ref().unwrap().contains(said), "{sql}: {error:?}"),
                None => assert_eq!(error, None, "{sql}"),
            }
        }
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
        for n in 0..20 {
            db = Connection::open(directory.path().join("cell.db")).unwrap();
            load(&mut db, pieces("SELECT 1", 9), limits(&n.to_string())).unwrap();
        }
        assert_eq!(done(&db, "3").unwrap(), None);
        assert!(done(&db, "4").unwrap().is_some() && done(&db, "19").unwrap().is_some());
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
}
