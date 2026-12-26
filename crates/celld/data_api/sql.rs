// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! SQL of a caller from outside, in one transaction, without the application.
//!
//! The request and the answer are lines of JSON. Each line of the request is one
//! statement, or one operation on the KV of the object, and it runs before the next one is
//! read. So neither the request nor the answer is ever in memory as a whole.
//!
//! Every value arrives as it is stored. An integer has no decimal point and all its
//! digits, and a real number has a point or an exponent. What JSON has no form for is an
//! object with one key: `{"base64": …}` for a BLOB, `{"real": "Infinity"}`, and
//! `{"text_base64": …}` for text that is not UTF-8.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use rusqlite::fallible_iterator::FallibleIterator as _;
use rusqlite::types::{ToSql, ToSqlOutput, Value as SqlValue, ValueRef};
use rusqlite::{Batch, Connection, StatementStatus};
use serde_json::{json, Value};

use super::export::{Error as SinkError, Sink};
use super::v8value;

/// The most bytes of one line. A row of SQLite has at most 2.2 million here, and BASE64
/// or the escapes of JSON make it longer.
const LINE_BYTES: usize = 8 << 20;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// SQL that writes has to be asked for.
    pub write: bool,
    /// Only the numbers of each statement, without its columns and rows.
    pub summary: bool,
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    sql: Option<String>,
    #[serde(default)]
    args: Vec<Value>,
    kv: Option<Kv>,
    key: Option<String>,
    /// As [`v8value`] has it.
    #[serde(default, deserialize_with = "given")]
    value: Option<Value>,
    /// The value as it is stored, in place of `value`.
    base64: Option<String>,
    prefix: Option<String>,
    after: Option<String>,
    limit: Option<usize>,
    /// List the values as they are stored.
    #[serde(default)]
    raw: bool,
}

/// What a line does to the KV of the object.
#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kv {
    List,
    Put,
    Delete,
    /// Delete every key.
    Clear,
}

/// JSON null is a value too.
fn given<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Option<Value>, D::Error> {
    serde::Deserialize::deserialize(from).map(Some)
}

#[derive(Debug)]
pub enum Error {
    /// The statement of this number, from 0.
    Statement(u64, String),
    /// The request is not what it has to be, or did not arrive to its end.
    Request(String),
    /// Nobody reads the answer any more, or the time is over.
    Closed,
    Database(rusqlite::Error),
}

impl From<SinkError> for Error {
    fn from(error: SinkError) -> Self {
        match error {
            SinkError::Closed => Error::Closed,
            SinkError::Refused(why) => Error::Request(why),
            SinkError::Sqlite(error) => Error::Database(error),
        }
    }
}

impl Error {
    /// The last line of an answer that is not complete.
    pub fn line(&self, state: &str) -> Value {
        match self {
            Error::Statement(index, why) => {
                json!({"error": why, "errorIndex": index, "state": state})
            }
            Error::Request(why) => json!({"error": why, "state": state}),
            Error::Closed => json!({"error": "the request was given up", "state": state}),
            Error::Database(error) => json!({"error": error.to_string(), "state": state}),
        }
    }
}

/// The lines of a body that arrives in pieces.
pub struct Lines<P> {
    pieces: P,
    held: Vec<u8>,
    /// What of `held` was given out, and what has no end of a line.
    given: usize,
    seen: usize,
    ended: bool,
}

impl<P: Iterator<Item = Result<Vec<u8>, String>>> Lines<P> {
    pub fn new(pieces: P) -> Self {
        Self {
            pieces,
            held: Vec::new(),
            given: 0,
            seen: 0,
            ended: false,
        }
    }

    /// The next line that is not empty, or none after the last one.
    fn next<T: serde::de::DeserializeOwned>(&mut self) -> Result<Option<T>, String> {
        loop {
            let end = self.held[self.seen..]
                .iter()
                .position(|byte| *byte == b'\n');
            let end = end.map(|at| self.seen + at);
            let end = end.or_else(|| self.ended.then_some(self.held.len()));
            let Some(end) = end else {
                self.seen = self.held.len();
                if self.held.len() - self.given > LINE_BYTES {
                    return Err(format!("a line has more than {LINE_BYTES} bytes"));
                }
                self.more()?;
                continue;
            };
            let line = self.held[self.given..end].trim_ascii();
            let parsed = (!line.is_empty()).then(|| serde_json::from_slice(line));
            let over = self.ended && end == self.held.len();
            self.given = (end + 1).min(self.held.len());
            self.seen = self.given;
            match parsed {
                Some(parsed) => return parsed.map(Some).map_err(|error| error.to_string()),
                None if over => return Ok(None),
                None => {}
            }
        }
    }

    fn more(&mut self) -> Result<(), String> {
        self.held.drain(..self.given);
        self.seen -= self.given;
        self.given = 0;
        match self.pieces.next() {
            Some(piece) => self.held.extend_from_slice(&piece?),
            None => self.ended = true,
        }
        Ok(())
    }
}

/// What all statements together did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Total {
    pub statements: u64,
    pub rows: u64,
}

/// Run the statements on a connection that has its guards and its transaction.
pub fn run(
    db: &Connection,
    scope: &str,
    lines: &mut Lines<impl Iterator<Item = Result<Vec<u8>, String>>>,
    summary: bool,
    answer: &mut impl Sink,
) -> Result<Total, Error> {
    let mut total = Total::default();
    loop {
        let index = total.statements;
        let next: Option<Line> = lines
            .next()
            .map_err(|why| Error::Request(format!("statement {index}: {why}")))?;
        let Some(next) = next else {
            return Ok(total);
        };
        let ran = match (&next.sql, next.kv) {
            // Without this the authorizer takes it for SQL of celld, which may touch the
            // tables of celld.
            (Some(sql), None) => {
                crate::storage::as_user_sql(|| statement(db, sql, &next.args, summary, answer))
            }
            (None, Some(kv)) => key_value(db, scope, kv, &next, summary, answer),
            _ => Err(Failed::Sql("a line has either sql or kv".into())),
        };
        total.rows += ran.map_err(|error| match error {
            Failed::Sql(why) => Error::Statement(index, why),
            Failed::Answer(error) => error.into(),
        })?;
        total.statements += 1;
    }
}

enum Failed {
    Sql(String),
    Answer(SinkError),
}

impl From<rusqlite::Error> for Failed {
    fn from(error: rusqlite::Error) -> Self {
        Failed::Sql(error.to_string())
    }
}

impl From<SinkError> for Failed {
    fn from(error: SinkError) -> Self {
        Failed::Answer(error)
    }
}

fn statement(
    db: &Connection,
    sql: &str,
    args: &[Value],
    summary: bool,
    answer: &mut impl Sink,
) -> Result<u64, Failed> {
    let mut batch = Batch::new(db, sql);
    let Some(mut statement) = batch.next()? else {
        return Err(Failed::Sql("there is no statement in it".into()));
    };
    if batch.next()?.is_some() {
        return Err(Failed::Sql("there is more than one statement in it".into()));
    }
    let wanted = statement.parameter_count();
    if wanted != args.len() {
        let given = args.len();
        return Err(Failed::Sql(format!(
            "it takes {wanted} args and has {given}"
        )));
    }
    for (at, arg) in args.iter().enumerate() {
        let arg = argument(arg).map_err(|why| Failed::Sql(format!("arg {at}: {why}")))?;
        statement.raw_bind_parameter(at + 1, arg)?;
    }
    if !summary {
        let columns: Vec<_> = statement.column_names().collect();
        answer.push(&format!("{}\n", json!({ "columns": columns })))?;
    }
    let columns = statement.column_count();
    let before = db.total_changes();
    let mut rows = statement.raw_query();
    let (mut answered, mut line) = (0, String::new());
    while let Some(row) = rows.next()? {
        answered += 1;
        if summary {
            continue;
        }
        line.clear();
        for column in 0..columns {
            line.push(if column == 0 { '[' } else { ',' });
            write_value(row.get_ref(column)?, &mut line);
        }
        line.push_str("]\n");
        answer.push(&line)?;
    }
    drop(rows);
    // As `d1_rows_read` in `storage.rs` counts them.
    let steps = statement.get_status(StatementStatus::FullscanStep) as u64;
    let read = answered.max(steps + u64::from(steps > 0));
    let changes = db.total_changes() - before;
    let mut numbers = json!({"changes": changes, "rowsRead": read, "rowsWritten": changes});
    if changes > 0 {
        numbers["lastRowId"] = db.last_insert_rowid().into();
    }
    answer.push(&format!("{numbers}\n"))?;
    Ok(answered)
}

fn key_value(
    db: &Connection,
    scope: &str,
    kv: Kv,
    line: &Line,
    summary: bool,
    answer: &mut impl Sink,
) -> Result<u64, Failed> {
    let key = || {
        let key = line.key.as_deref().filter(|key| !key.is_empty());
        key.ok_or_else(|| Failed::Sql("it takes a key".into()))
    };
    let changes = match kv {
        Kv::List => return list(db, scope, line, summary, answer),
        Kv::Put => {
            let bytes = match (&line.value, &line.base64) {
                (Some(value), None) => v8value::from_json(value).map_err(|error| error.to_string()),
                (None, Some(text)) => BASE64.decode(text).map_err(|error| error.to_string()),
                _ => Err("it takes either value or base64".into()),
            };
            let bytes = bytes.map_err(Failed::Sql)?;
            let put = db.prepare_cached(crate::storage::KV_PUT_SQL);
            put?.execute((scope, key()?, bytes))?
        }
        Kv::Delete => {
            let delete = db.prepare_cached(crate::storage::KV_DELETE_SQL);
            delete?.execute((scope, key()?))?
        }
        Kv::Clear => db.execute("DELETE FROM _cf_KV WHERE scope = ?", [scope])?,
    };
    let numbers = json!({"changes": changes, "rowsRead": 0, "rowsWritten": changes});
    answer.push(&format!("{numbers}\n"))?;
    Ok(0)
}

/// The keys in the order of `storage.list()`, one on each line.
fn list(
    db: &Connection,
    scope: &str,
    line: &Line,
    summary: bool,
    answer: &mut impl Sink,
) -> Result<u64, Failed> {
    let (after, prefix) = (line.after.as_deref(), line.prefix.as_deref());
    let (sql, parameters) =
        crate::storage::list_query(scope, None, None, after, prefix, line.limit, false);
    let mut statement = db.prepare(&sql)?;
    let mut rows = statement.query(rusqlite::params_from_iter(parameters))?;
    let (mut listed, mut last) = (0, None);
    while let Some(row) = rows.next()? {
        listed += 1;
        let key: String = row.get(0)?;
        if !summary {
            let shown = shown(row.get_ref(1)?, &key, line.raw);
            answer.push(&format!("{shown}\n"))?;
        }
        last = Some(key);
    }
    // With fewer keys than the limit there are no more.
    let cursor = last.filter(|_| line.limit.is_some_and(|limit| listed >= limit as u64));
    let numbers = json!({"changes": 0, "rowsRead": listed, "rowsWritten": 0, "cursor": cursor});
    answer.push(&format!("{numbers}\n"))?;
    Ok(listed)
}

fn shown(value: ValueRef<'_>, key: &str, raw: bool) -> Value {
    let (bytes, value) = match value {
        ValueRef::Text(text) => {
            let value = std::str::from_utf8(text).map_err(|error| error.to_string());
            let value = value
                .and_then(|text| v8value::text_to_json(text).map_err(|error| error.to_string()));
            (text, value)
        }
        ValueRef::Blob(bytes) => (
            bytes,
            v8value::to_json(bytes).map_err(|error| error.to_string()),
        ),
        _ => return json!({"key": key, "error": "the stored value is damaged"}),
    };
    match value {
        Ok(value) if !raw => json!({"key": key, "value": value}),
        Err(error) if !raw => json!({"key": key, "base64": BASE64.encode(bytes), "error": error}),
        _ => json!({"key": key, "base64": BASE64.encode(bytes)}),
    }
}

fn write_value(value: ValueRef<'_>, line: &mut String) {
    use std::fmt::Write as _;
    let written = match value {
        ValueRef::Null => write!(line, "null"),
        ValueRef::Integer(number) => write!(line, "{number}"),
        // This writes 1.0 as `1.0`, and as many digits as it takes to read it back.
        ValueRef::Real(number) if number.is_finite() => write!(line, "{}", json!(number)),
        ValueRef::Real(number) if number > 0.0 => write!(line, r#"{{"real":"Infinity"}}"#),
        ValueRef::Real(_) => write!(line, r#"{{"real":"-Infinity"}}"#),
        ValueRef::Text(text) => match std::str::from_utf8(text) {
            Ok(text) => write!(line, "{}", json!(text)),
            Err(_) => write!(line, r#"{{"text_base64":"{}"}}"#, BASE64.encode(text)),
        },
        ValueRef::Blob(blob) => write!(line, r#"{{"base64":"{}"}}"#, BASE64.encode(blob)),
    };
    written.expect("a string takes text");
}

enum Argument {
    Value(SqlValue),
    /// Text that is not UTF-8.
    Text(Vec<u8>),
}

impl ToSql for Argument {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        match self {
            Argument::Value(value) => value.to_sql(),
            Argument::Text(text) => Ok(ToSqlOutput::Borrowed(ValueRef::Text(text))),
        }
    }
}

fn argument(value: &Value) -> Result<Argument, String> {
    let bytes = |text: &str| BASE64.decode(text).map_err(|error| error.to_string());
    let value = match value {
        Value::Null => SqlValue::Null,
        Value::Number(number) => match (number.as_i64(), number.is_f64()) {
            (Some(number), _) => SqlValue::Integer(number),
            (None, true) => SqlValue::Real(number.as_f64().unwrap_or_default()),
            (None, false) => return Err(format!("{number} is too large for an integer")),
        },
        Value::String(text) => SqlValue::Text(text.clone()),
        Value::Object(object) if object.len() == 1 => {
            let (kind, inner) = object.iter().next().expect("it has one key");
            match (kind.as_str(), inner.as_str()) {
                ("base64", Some(text)) => SqlValue::Blob(bytes(text)?),
                ("text_base64", Some(text)) => return Ok(Argument::Text(bytes(text)?)),
                ("real", Some("Infinity")) => SqlValue::Real(f64::INFINITY),
                ("real", Some("-Infinity")) => SqlValue::Real(f64::NEG_INFINITY),
                _ => return Err(format!("{value} is no value of SQLite")),
            }
        }
        _ => return Err(format!("{value} is no value of SQLite")),
    };
    Ok(Argument::Value(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Answer(String);

    impl Sink for Answer {
        fn push(&mut self, text: &str) -> Result<(), SinkError> {
            self.0.push_str(text);
            Ok(())
        }
    }

    fn database(read_only: bool) -> Connection {
        let mut db = Connection::open_in_memory().unwrap();
        crate::storage::guard_engine(&db, true).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v);
             CREATE TABLE _cf_KV (scope TEXT, k TEXT, v TEXT, PRIMARY KEY (scope, k));
             CREATE VIRTUAL TABLE words USING fts5(word);
             INSERT INTO words VALUES ('hello world');",
        )
        .unwrap();
        match read_only {
            true => crate::storage::guard_reads(&mut db).unwrap(),
            false => crate::storage::guard_sql(&mut db).unwrap(),
        }
        db
    }

    /// The answer to a body that arrives in pieces of `bytes`.
    fn ask_in(db: &Connection, body: &str, bytes: usize) -> (String, Result<Total, Error>) {
        let pieces = body
            .as_bytes()
            .chunks(bytes)
            .map(|piece| Ok(piece.to_vec()));
        let mut lines = Lines::new(pieces);
        let mut answer = Answer(String::new());
        let ran = run(db, "Room:one", &mut lines, false, &mut answer);
        (answer.0, ran)
    }

    fn ask(db: &Connection, sql: &str, args: Value) -> (String, Result<Total, Error>) {
        ask_in(
            db,
            &format!("{}\n", json!({"sql": sql, "args": args})),
            1000,
        )
    }

    #[test]
    fn values_come_back_as_they_are() {
        let db = database(false);
        let values = r#"[9007199254740993,-9223372036854775808,1.0,1,-0.0,0.1,1e300,"a\u0000b","","null",null,{"base64":""},{"base64":"AP8="},{"real":"Infinity"},{"real":"-Infinity"},{"text_base64":"/w=="}]"#;
        let args: Value = serde_json::from_str(values).unwrap();
        let count = args.as_array().unwrap().len();
        let marks = vec!["(?)"; count].join(",");
        let (_, wrote) = ask(
            &db,
            &format!("INSERT INTO t (v) VALUES {marks}"),
            args.clone(),
        );
        assert_eq!(wrote.unwrap().rows, 0);
        let (answer, _) = ask(&db, "SELECT v FROM t ORDER BY id", json!([]));
        let lines: Vec<_> = answer.lines().collect();
        assert_eq!(lines[0], r#"{"columns":["v"]}"#);
        let back: Vec<Value> = lines[1..=count]
            .iter()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()[0].clone())
            .collect();
        assert_eq!(Value::from(back), args);
        assert_eq!(
            lines[1..5],
            [
                "[9007199254740993]",
                "[-9223372036854775808]",
                "[1.0]",
                "[1]"
            ]
        );
        let (types, _) = ask(
            &db,
            "SELECT group_concat(typeof(v)) FROM t WHERE id IN (3, 4, 12, 16)",
            json!([]),
        );
        assert!(types.contains("real,integer,blob,text"), "{types}");
    }

    #[test]
    fn columns_of_one_name_and_of_no_rows_are_there() {
        let db = database(true);
        let (answer, ran) = ask(&db, "SELECT id, v, v FROM t", json!([]));
        assert_eq!(
            ran.unwrap(),
            Total {
                statements: 1,
                rows: 0
            }
        );
        assert!(
            answer.starts_with("{\"columns\":[\"id\",\"v\",\"v\"]}\n"),
            "{answer}"
        );
    }

    #[test]
    fn the_size_of_a_piece_does_not_matter() {
        let db = database(true);
        let body = "\n\n{\"sql\":\"SELECT 1\"}\r\n{\"sql\":\"SELECT ?\",\"args\":[\"\\n\"]}";
        let whole = ask_in(&db, body, 1000);
        assert_eq!(
            whole.1.unwrap(),
            Total {
                statements: 2,
                rows: 2
            }
        );
        for bytes in 1..20 {
            assert_eq!(ask_in(&db, body, bytes).0, whole.0);
        }
        assert_eq!(ask_in(&db, "", 1).1.unwrap(), Total::default());
        let long = "x".repeat(LINE_BYTES + 2);
        assert!(matches!(
            ask_in(&db, &long, 1 << 20).1,
            Err(Error::Request(_))
        ));
    }

    #[test]
    fn a_read_changes_neither_the_database_nor_the_connection() {
        let db = database(true);
        for sql in [
            "EXPLAIN PRAGMA writable_schema=ON",
            "PRAGMA foreign_keys=OFF",
            "EXPLAIN PRAGMA foreign_keys=OFF",
            "PRAGMA case_sensitive_like=ON",
            "PRAGMA optimize",
            "PRAGMA user_version=7",
            "PRAGMA journal_mode",
            "PRAGMA wal_checkpoint",
            "PRAGMA query_only=OFF",
            "WITH one AS (SELECT 1) DELETE FROM t WHERE id IN one",
            "INSERT INTO t (v) VALUES (1) RETURNING id",
            "CREATE TABLE u (x)",
            "CREATE TEMP TABLE u (x)",
            "INSERT INTO words(words) VALUES ('optimize')",
            "DROP TABLE t",
            "ANALYZE",
            "REINDEX",
            "ATTACH ':memory:' AS other",
            "VACUUM",
            "VACUUM INTO '/tmp/copy'",
            "BEGIN",
            "COMMIT",
            "SAVEPOINT s",
            "SELECT load_extension('x')",
            "SELECT * FROM _cf_KV",
            "SELECT 1; SELECT 2",
            "",
        ] {
            let (_, ran) = ask(&db, sql, json!([]));
            assert!(matches!(ran, Err(Error::Statement(0, _))), "{sql}: {ran:?}");
        }
        let keys: bool = db
            .pragma_query_value(None, "foreign_keys", |row| row.get(0))
            .unwrap();
        assert!(keys);
    }

    type NoGuard = fn(rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization;

    /// What each pragma says of the connection and the file, without a guard.
    fn settings(db: &mut Connection, pragmas: &[String]) -> Vec<String> {
        db.authorizer(None::<NoGuard>).unwrap();
        let said = pragmas.iter().map(|pragma| {
            let value = db.query_row(&format!("PRAGMA {pragma}"), [], |row| {
                row.get::<_, rusqlite::types::Value>(0)
            });
            format!("{pragma}: {value:?}")
        });
        let mut said: Vec<_> = said.collect();
        let like: bool = db
            .query_row("SELECT 'A' LIKE 'a'", [], |row| row.get(0))
            .unwrap();
        said.push(format!("LIKE: {like}"));
        crate::storage::guard_reads(db).unwrap();
        said
    }

    /// Every pragma that SQLite has, in every form. The connection is the one of the cell.
    #[test]
    fn no_form_of_a_pragma_changes_the_connection() {
        let mut db = database(true);
        db.authorizer(None::<NoGuard>).unwrap();
        let mut names = db.prepare("PRAGMA pragma_list").unwrap();
        let pragmas: Vec<String> = names
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        drop(names);
        assert!(pragmas.len() > 50, "{pragmas:?}");
        // These work when they are asked, or tell what the test itself did.
        let works = [
            "data_version",
            "incremental_vacuum",
            // Each pragma that is read as a table joins it.
            "module_list",
            "optimize",
            "shrink_memory",
            "wal_checkpoint",
        ];
        let kept = pragmas
            .iter()
            .filter(|name| !works.contains(&name.as_str()));
        let kept: Vec<String> = kept.cloned().collect();
        let before = settings(&mut db, &kept);
        let mut ran = 0;
        for name in &pragmas {
            for value in [
                "", "=ON", "=OFF", "(ON)", "(0)", "=1", "(65538)", "(t)", "='x'",
            ] {
                for begin in [
                    "",
                    "EXPLAIN ",
                    "explain query plan ",
                    "EXPLAIN \u{feff}",
                    "EXPLAIN /* */ ",
                ] {
                    for schema in ["", "main."] {
                        let sql = format!("{begin}PRAGMA {schema}{name}{value}");
                        ran += usize::from(ask(&db, &sql, json!([])).1.is_ok());
                    }
                }
            }
            for table in ["", "(1)", "('t')", "(65538)"] {
                for sql in [
                    format!("SELECT * FROM pragma_{name}{table}"),
                    format!(
                        "WITH x AS (SELECT * FROM main.[PRAGMA_{name}]{table}) SELECT * FROM x"
                    ),
                ] {
                    ran += usize::from(ask(&db, &sql, json!([])).1.is_ok());
                }
            }
            assert_eq!(settings(&mut db, &kept), before, "{name}");
        }
        assert!(ran > 50, "only {ran} ran");
    }

    /// `pragma_optimize` is a table that writes. Its name in a text is not.
    #[test]
    fn a_table_that_writes_is_refused_and_its_name_is_not() {
        let mut db = database(false);
        db.execute("INSERT INTO t (v) VALUES (1)", []).unwrap();
        crate::storage::guard_reads(&mut db).unwrap();
        for (sql, reads) in [
            ("SELECT * FROM pragma_optimize", false),
            ("SELECT * FROM PRAGMA_Optimize(65538)", false),
            ("SELECT * FROM t, 'pragma_optimize'", false),
            ("SELECT 1 IN main.'pragma_optimize'", false),
            ("SELECT (SELECT count(*) FROM [pragma_optimize])", false),
            ("SELECT 'pragma_optimize' -- FROM pragma_optimize", true),
            ("SELECT id AS \"pragma_optimize\" FROM t", true),
            ("SELECT * FROM t WHERE v IN ('a', 'pragma_optimize')", true),
            ("SELECT * FROM pragma_table_info('pragma_optimize')", true),
        ] {
            let (_, ran) = ask(&db, sql, json!([]));
            assert_eq!(ran.is_ok(), reads, "{sql}: {ran:?}");
        }
    }

    /// One row of 2 MB, a statement of 100 KB, and a name of a column with quotes.
    #[test]
    fn a_long_row_and_odd_names_come_back() {
        let db = database(false);
        let bytes: Vec<u8> = (0..2_000_000_u32).map(|n| (n % 251) as u8).collect();
        let long = json!({"base64": BASE64.encode(&bytes)});
        let text = "й'\"\n".repeat(200_000);
        let insert = "INSERT INTO t (v) VALUES (?), (?)";
        ask(&db, insert, json!([long, text])).1.unwrap();
        let (answer, ran) = ask(
            &db,
            "SELECT v AS \"a \"\"b\n\" FROM t ORDER BY id",
            json!([]),
        );
        assert_eq!(ran.unwrap().rows, 2);
        let lines: Vec<Value> = answer
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines[0]["columns"][0], "a \"b\n");
        assert_eq!((&lines[1][0], &lines[2][0]), (&long, &json!(text)));
        let sql = format!("SELECT '{}'", "x".repeat(99_000));
        ask(&db, &sql, json!([])).1.unwrap();
        ask(&db, &format!("{sql}{}", " ".repeat(2000)), json!([]))
            .1
            .unwrap_err();
    }

    #[test]
    fn a_read_can_look_at_the_schema_and_at_indexes() {
        let db = database(true);
        for sql in [
            "PRAGMA table_info(t)",
            "PRAGMA table_list",
            "PRAGMA index_list(t)",
            "PRAGMA foreign_key_check",
            "PRAGMA foreign_keys",
            "SELECT name FROM pragma_table_info('t')",
            "SELECT name FROM sqlite_schema",
            "EXPLAIN QUERY PLAN SELECT * FROM t",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5) SELECT i FROM n",
            "SELECT * FROM words WHERE words MATCH 'hello'",
            "SELECT vec_length('[1, 2]')",
        ] {
            let (_, ran) = ask(&db, sql, json!([]));
            assert!(ran.is_ok(), "{sql}: {ran:?}");
        }
    }

    #[test]
    fn the_wrong_args_are_refused() {
        let db = database(true);
        for args in [
            json!([]),
            json!([1, 2]),
            json!([true]),
            json!([[1]]),
            json!([{"base64": "?"}]),
            json!([u64::MAX]),
        ] {
            let (_, ran) = ask(&db, "SELECT ?", args.clone());
            assert!(
                matches!(ran, Err(Error::Statement(0, _))),
                "{args}: {ran:?}"
            );
        }
    }

    fn ask_lines(db: &Connection, lines: &[Value]) -> (Vec<Value>, Result<Total, Error>) {
        let body: Vec<_> = lines.iter().map(Value::to_string).collect();
        let (answer, ran) = ask_in(db, &body.join("\n"), 1000);
        let lines = answer
            .lines()
            .map(|line| serde_json::from_str(line).unwrap());
        (lines.collect(), ran)
    }

    #[test]
    fn keys_are_listed_by_page_and_put_back_as_they_were() {
        let db = database(false);
        let date = json!({"$": "date", "v": 1});
        let (_, ran) = ask_lines(
            &db,
            &[
                json!({"kv": "put", "key": "b", "value": null}),
                json!({"kv": "put", "key": "a", "value": date}),
                json!({"kv": "put", "key": "c1", "value": 1}),
                json!({"kv": "put", "key": "é", "value": [1]}),
                json!({"kv": "delete", "key": "none"}),
            ],
        );
        ran.unwrap();
        // The keys of a facet, or of anybody else, are not touched.
        db.execute("INSERT INTO _cf_KV VALUES ('other', 'x', '1')", [])
            .unwrap();
        db.execute(
            "INSERT INTO _cf_KV VALUES ('Room:one', 'd', '{\"$\":1}')",
            [],
        )
        .unwrap();
        let (first, _) = ask_lines(&db, &[json!({"kv": "list", "limit": 2})]);
        assert_eq!(first[0], json!({"key": "a", "value": date}));
        assert_eq!(first[1], json!({"key": "b", "value": null}));
        assert_eq!(first[2]["cursor"], "b");
        let (rest, _) = ask_lines(&db, &[json!({"kv": "list", "after": "b", "limit": 9})]);
        let keys: Vec<_> = rest
            .iter()
            .filter_map(|line| line["key"].as_str())
            .collect();
        assert_eq!(keys, ["c1", "d", "é"]);
        assert_eq!(rest[1]["value"], json!({"$": "object", "v": {"$": 1}}));
        assert_eq!(rest[3]["cursor"], Value::Null);
        let (some, _) = ask_lines(&db, &[json!({"kv": "list", "prefix": "c"})]);
        assert_eq!(some.len(), 2);

        // All of it as bytes, cleared, and back in one transaction.
        let (raw, _) = ask_lines(&db, &[json!({"kv": "list", "raw": true})]);
        let mut back = vec![json!({"kv": "clear"})];
        for line in &raw[..4] {
            back.push(json!({"kv": "put", "key": line["key"], "base64": line["base64"]}));
        }
        let (answer, ran) = ask_lines(&db, &back);
        ran.unwrap();
        assert_eq!(answer[0]["changes"], 5);
        let (again, _) = ask_lines(&db, &[json!({"kv": "list", "raw": true, "limit": 4})]);
        assert_eq!(again[..4], raw[..4]);
        let others: u64 = db
            .query_row(
                "SELECT count(*) FROM _cf_KV WHERE scope = 'other'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(others, 1);
    }

    #[test]
    fn a_read_changes_no_key_and_a_wrong_line_is_refused() {
        let db = database(true);
        ask_lines(&db, &[json!({"kv": "list"})]).1.unwrap();
        for line in [
            json!({"kv": "put", "key": "a", "value": 1}),
            json!({"kv": "delete", "key": "a"}),
            json!({"kv": "clear"}),
            json!({"kv": "put", "key": "a"}),
            json!({"kv": "put", "value": 1}),
            json!({"kv": "list", "sql": "SELECT 1"}),
            json!({}),
        ] {
            let (_, ran) = ask_lines(&db, std::slice::from_ref(&line));
            assert!(
                matches!(ran, Err(Error::Statement(0, _))),
                "{line}: {ran:?}"
            );
        }
        let (_, ran) = ask_lines(&db, &[json!({"sqll": "SELECT 1"})]);
        assert!(matches!(ran, Err(Error::Request(_))));
    }
}
