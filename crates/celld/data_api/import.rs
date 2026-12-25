// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An SQL file goes into a database as one transaction: all of it, or nothing.
//!
//! The file is read as it arrives, one statement at a time. Its statements have the
//! guards of the statements of the application. Foreign keys are off meanwhile, as in the
//! dumps of SQLite, and the whole database is checked at the end: a table can come before
//! the one that it refers to, which SQLite refuses otherwise, also with
//! `PRAGMA defer_foreign_keys`.

use rusqlite::{hooks::AuthContext, hooks::Authorization, Connection};

use super::statements::{Broken, Statements};

/// The most bytes of one statement, as in D1.
const STATEMENT_BYTES: usize = 100_000;

#[derive(Debug, PartialEq)]
pub struct Loaded {
    pub statements: u64,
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
    /// Rows refer to others that are not there.
    ForeignKey(String),
    /// The file did not arrive to its end.
    Cut(std::io::Error),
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
            Error::Cut(error) => write!(f, "the file did not arrive whole: {error}"),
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

type NoGuard = fn(AuthContext<'_>) -> Authorization;

/// Run the file on a connection of its own, which has been through
/// [`crate::storage::guard_engine`] and has no transaction. An error undoes everything.
pub fn load(
    db: &mut Connection,
    pieces: impl IntoIterator<Item = std::io::Result<bytes::Bytes>>,
) -> Result<Loaded, Error> {
    db.execute_batch("PRAGMA foreign_keys = OFF; BEGIN IMMEDIATE")?;
    let loaded = run(db, pieces);
    // What follows is of celld, and the file has none of it.
    db.authorizer(None::<NoGuard>)?;
    let ended = loaded.and_then(|loaded| {
        if let Some(broken) = broken_reference(db)? {
            return Err(Error::ForeignKey(broken));
        }
        db.execute_batch("COMMIT")?;
        Ok(loaded)
    });
    if !db.is_autocommit() {
        db.execute_batch("ROLLBACK")?;
    }
    ended
}

fn run(
    db: &mut Connection,
    pieces: impl IntoIterator<Item = std::io::Result<bytes::Bytes>>,
) -> Result<Loaded, Error> {
    crate::storage::guard_sql(db).map_err(|error| Error::Statement {
        number: 0,
        line: 0,
        why: format!("{error:#}"),
    })?;
    let mut statements = Statements::new(STATEMENT_BYTES);
    let mut number = 0;
    let mut each = |sql: &str, line: u64| {
        number += 1;
        statement(db, sql).map_err(|why| Error::Statement { number, line, why })
    };
    for piece in pieces {
        statements.push(&piece.map_err(Error::Cut)?, &mut each)?;
    }
    statements.finish(&mut each)?;
    Ok(Loaded { statements: number })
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

/// The first row that refers to nothing.
fn broken_reference(db: &Connection) -> Result<Option<String>, Error> {
    let mut check = db.prepare("PRAGMA foreign_key_check")?;
    let mut rows = check.query([])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let (table, rowid): (String, Option<i64>) = (row.get(0)?, row.get(1)?);
    let parent: String = row.get(2)?;
    let row = rowid.map_or(String::new(), |rowid| format!(" {rowid}"));
    Ok(Some(format!(
        "row{row} of {table} refers to nothing in {parent}"
    )))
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

    fn pieces(sql: &str, bytes: usize) -> Vec<std::io::Result<bytes::Bytes>> {
        let chunks = sql.as_bytes().chunks(bytes);
        chunks
            .map(|chunk| Ok(bytes::Bytes::copy_from_slice(chunk)))
            .collect()
    }

    fn tables(db: &Connection) -> Vec<String> {
        let sql = "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name";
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
            let loaded = load(&mut db, pieces(sql, bytes)).unwrap();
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
            let error = load(&mut db, pieces(&format!("{good}{rest}"), 16)).unwrap_err();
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
            let error = load(&mut db, pieces(sql, 100)).expect_err(sql).to_string();
            assert!(error.contains("not authorized") || error.contains("prohibited"), "{sql}: {error}");
        }
    }

    #[test]
    fn a_file_that_is_cut_leaves_nothing() {
        let (_directory, mut db) = empty();
        let mut cut = pieces("CREATE TABLE new (x);", 100);
        cut.push(Err(std::io::ErrorKind::UnexpectedEof.into()));
        let error = load(&mut db, cut).unwrap_err();
        assert!(matches!(error, Error::Cut(_)), "{error}");
        assert_eq!(tables(&db), ["before"]);
    }
}
