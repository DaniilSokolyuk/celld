// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A database as SQL that builds an equal one in an empty database.
//!
//! Which tables go into it, and in which order, follows `d1_export.rs` of
//! anolilab/celld (aa242d6), with its tests. That one collects the text in memory and
//! refuses a row that needs a statement above the limit. This one sends the text on
//! while it reads, and writes such a row in parts.
//!
//! Tables come first, then the rows, then indexes, triggers and views, so that loading
//! a table fires no trigger. Left out are the tables of celld and of SQLite, those in
//! which a virtual table keeps its data, and the values of generated columns.

use std::collections::HashMap;
use std::fmt::Write as _;

use rusqlite::types::ValueRef;
use rusqlite::Connection;

/// Below the limit of a statement in a cell (100,000 bytes).
const STATEMENT_BYTES: usize = 98_000;
/// A row that is too long for one statement gets its values above this size in parts.
/// The others fit then: a table has at most 100 columns.
const WHOLE_VALUE_BYTES: usize = 800;
/// What one part has of a value. As a literal it can take twice as much.
const PART_BYTES: usize = 45_000;

#[derive(Clone, Debug)]
pub struct Options {
    /// Only these tables, with their indexes and triggers. Empty for all.
    pub tables: Vec<String>,
    pub schema: bool,
    pub data: bool,
}

#[derive(Debug)]
pub enum Error {
    /// The request asks for something that is not there.
    Refused(String),
    Sqlite(rusqlite::Error),
    /// The receiver takes no more.
    Closed,
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

type Result<T> = std::result::Result<T, Error>;

/// Takes the text, in pieces that end with a statement.
pub trait Sink {
    fn push(&mut self, text: &str) -> Result<()>;
}

struct Object {
    kind: String,
    name: String,
    table: String,
    sql: String,
}

struct Table {
    name: String,
    sql: String,
    is_virtual: bool,
    without_rowid: bool,
    /// The last value of its `AUTOINCREMENT`.
    counter: Option<i64>,
}

/// What an export writes, read from the schema.
pub struct Plan {
    tables: Vec<Table>,
    /// Indexes, triggers and views.
    others: Vec<String>,
    schema: bool,
    data: bool,
    /// A name that no table has, for the values that come in parts.
    parts: String,
}

pub struct Written {
    pub tables: usize,
    pub rows: u64,
}

impl Plan {
    /// The caller has a read transaction open, so that the schema and the rows belong to
    /// one state.
    pub fn read(db: &Connection, options: &Options) -> Result<Self> {
        assert!(!db.is_autocommit(), "an export needs a read transaction");
        if !options.schema && !options.data {
            let error = "nothing to export: neither the schema nor the rows";
            return Err(Error::Refused(error.to_owned()));
        }
        let objects = objects(db)?;
        let kinds = kinds(db)?;
        let is_virtual = |name: &str| kinds.get(name).is_some_and(|(kind, _)| kind == "virtual");
        let is_vec0 = |object: &&Object| {
            is_virtual(&object.name)
                && Virtual::parse(&object.sql).is_some_and(|table| table.module == "vec0")
        };
        let vectors: Vec<String> = (objects.iter())
            .filter(is_vec0)
            .map(|object| object.name.to_ascii_lowercase())
            .collect();
        let of_application = |object: &&Object| {
            object.kind == "table"
                && !is_internal(&object.name)
                && !vectors
                    .iter()
                    .any(|table| keeps_data_of(table, &object.name))
                && (kinds.get(&object.name)).is_none_or(|(kind, _)| kind != "shadow")
        };
        let mut chosen: Vec<&Object> = objects.iter().filter(of_application).collect();
        let whole = options.tables.is_empty();
        if !whole {
            let named = |object: &Object, name: &String| object.name.eq_ignore_ascii_case(name);
            for name in &options.tables {
                if !chosen.iter().any(|object| named(object, name)) {
                    let there: Vec<_> = chosen.iter().map(|object| &*object.name).collect();
                    let there = there.join(", ");
                    let error = format!("no such table: {name}; the tables are: {there}");
                    return Err(Error::Refused(error));
                }
            }
            chosen.retain(|object| options.tables.iter().any(|name| named(object, name)));
        }
        let is_view = |name: &str| objects.iter().any(|o| o.kind == "view" && o.name == name);
        let others = objects.iter().filter(|object| {
            let on_chosen = chosen.iter().any(|table| table.name == object.table);
            match object.kind.as_str() {
                "index" => on_chosen,
                "trigger" => on_chosen || whole && is_view(&object.table),
                "view" => whole,
                _ => false,
            }
        });
        let mut counters = counters(db, &objects)?;
        let mut parts = "celld_export_parts".to_owned();
        while objects.iter().any(|o| o.name.eq_ignore_ascii_case(&parts)) {
            parts.push('_');
        }
        Ok(Self {
            others: others.map(|object| object.sql.clone()).collect(),
            tables: (chosen.iter())
                .map(|object| {
                    let kind = kinds.get(&object.name);
                    Table {
                        name: object.name.clone(),
                        sql: object.sql.clone(),
                        is_virtual: is_virtual(&object.name),
                        without_rowid: kind.is_some_and(|(_, without)| *without),
                        counter: counters.remove(&object.name),
                    }
                })
                .collect(),
            schema: options.schema,
            data: options.data,
            parts,
        })
    }

    pub fn write(&self, db: &Connection, sink: &mut dyn Sink) -> Result<Written> {
        let mut rows = 0;
        if self.data {
            // A row can come before the one that it refers to.
            sink.push("PRAGMA defer_foreign_keys=TRUE;\n")?;
        }
        if self.schema {
            for table in &self.tables {
                sink.push(&format!("{};\n", table.sql))?;
            }
        }
        let mut rebuild = Vec::new();
        if self.data {
            let mut parts = Parts {
                table: identifier(&self.parts),
                exists: false,
            };
            for table in &self.tables {
                let name = identifier(&table.name);
                let parsed = table
                    .is_virtual
                    .then(|| Virtual::parse(&table.sql))
                    .flatten();
                match parsed.as_ref().map(|parsed| (&*parsed.module, parsed)) {
                    Some(("fts5vocab", _)) => continue,
                    Some(("fts5", parsed)) => match parsed.content() {
                        Content::Own => {}
                        Content::Elsewhere => {
                            rebuild.push(name);
                            continue;
                        }
                        Content::None => {
                            let name = name.replace(['\n', '\r'], " ");
                            sink.push(&format!(
                                "-- the rows of {name} are left out: a contentless fts5 \
                                 table does not store them\n"
                            ))?;
                            continue;
                        }
                    },
                    _ => {}
                }
                rows += table.write_rows(db, &mut parts, sink)?;
                if let Some(counter) = table.counter {
                    let name = text(&table.name);
                    sink.push(&format!(
                        "DELETE FROM sqlite_sequence WHERE name = {name};\n\
                         INSERT INTO sqlite_sequence (name, seq) VALUES ({name}, {counter});\n"
                    ))?;
                }
            }
            if parts.exists {
                sink.push(&format!("DROP TABLE {};\n", parts.table))?;
            }
        }
        if self.schema {
            for sql in &self.others {
                sink.push(&format!("{sql};\n"))?;
            }
        }
        for name in rebuild {
            sink.push(&format!("INSERT INTO {name}({name}) VALUES('rebuild');\n"))?;
        }
        Ok(Written {
            tables: self.tables.len(),
            rows,
        })
    }
}

impl Table {
    fn write_rows(&self, db: &Connection, parts: &mut Parts, sink: &mut dyn Sink) -> Result<u64> {
        let columns = columns(db, &self.name)?;
        // vec0 lists its rowid as a column.
        let is_rowid = |name: &str| self.is_virtual && name.eq_ignore_ascii_case("rowid");
        let stored = (columns.iter()).filter(|c| c.hidden == 0 && !is_rowid(&c.name));
        let mut names: Vec<String> = stored.clone().map(|c| identifier(&c.name)).collect();
        let mut keys: Vec<_> = stored.filter(|c| c.key > 0).collect();
        keys.sort_by_key(|column| column.key);
        let order = if self.without_rowid {
            let keys: Vec<_> = keys.iter().map(|c| identifier(&c.name)).collect();
            keys.join(", ")
        } else if self.is_virtual {
            // A vec0 table with a key of text numbers its rows itself.
            if keys.iter().all(|c| !c.kind.eq_ignore_ascii_case("TEXT")) {
                names.insert(0, "rowid".to_owned());
            }
            "rowid".to_owned()
        } else {
            // Another table can refer to a rowid, so it is kept where no column has it.
            let taken = |name: &&str| columns.iter().any(|c| c.name.eq_ignore_ascii_case(name));
            let rowid = ["rowid", "oid", "_rowid_"]
                .into_iter()
                .find(|name| !taken(name));
            let is_column = keys.len() == 1
                && keys[0].kind.eq_ignore_ascii_case("INTEGER")
                && !has_index_of_key(db, &self.name)?;
            match (is_column, rowid) {
                (true, _) => identifier(&keys[0].name),
                (false, Some(rowid)) => {
                    names.insert(0, rowid.to_owned());
                    rowid.to_owned()
                }
                (false, None) => String::new(),
            }
        };
        let table = identifier(&self.name);
        let list = names.join(", ");
        // Every column can be a generated one.
        let head = match list.as_str() {
            "" => format!("INSERT INTO {table} DEFAULT VALUES"),
            list => format!("INSERT INTO {table} ({list}) VALUES ("),
        };
        let mut select = format!(
            "SELECT {} FROM {table}",
            if list.is_empty() { "1" } else { &list }
        );
        if !order.is_empty() {
            select += &format!(" ORDER BY {order}");
        }
        let mut statement = db.prepare(&select)?;
        let mut rows = statement.query([])?;
        let (mut count, mut line) = (0, String::new());
        while let Some(row) = rows.next()? {
            let mut bytes = head.len() + 3;
            for index in 0..names.len() {
                bytes += 2 + size(row.get_ref(index)?);
            }
            let in_parts = bytes > STATEMENT_BYTES;
            if in_parts {
                parts.begin(sink)?;
            }
            line.clear();
            line.push_str(&head);
            for index in 0..names.len() {
                line.push_str(if index == 0 { "" } else { ", " });
                match row.get_ref(index)? {
                    long if in_parts && size(long) > WHOLE_VALUE_BYTES => {
                        line.push_str(&parts.write(index, long, sink)?);
                    }
                    value => literal(&mut line, value),
                }
            }
            line.push_str(if names.is_empty() { ";\n" } else { ");\n" });
            sink.push(&line)?;
            if in_parts {
                sink.push(&format!("DELETE FROM {};\n", parts.table))?;
            }
            count += 1;
        }
        Ok(count)
    }
}

/// A table of the file itself, for values that no statement can hold.
struct Parts {
    table: String,
    exists: bool,
}

impl Parts {
    fn begin(&mut self, sink: &mut dyn Sink) -> Result<()> {
        if !std::mem::replace(&mut self.exists, true) {
            sink.push(&format!(
                "CREATE TABLE {} (value INTEGER, part INTEGER, data, \
                 PRIMARY KEY (value, part)) WITHOUT ROWID;\n",
                self.table
            ))?;
        }
        Ok(())
    }

    /// Write the parts of a value, and answer the expression that puts them together.
    fn write(&self, index: usize, value: ValueRef<'_>, sink: &mut dyn Sink) -> Result<String> {
        let table = &self.table;
        let (bytes, is_blob) = match value {
            ValueRef::Text(bytes) => (bytes, false),
            ValueRef::Blob(bytes) => (bytes, true),
            _ => unreachable!("a number is short"),
        };
        for (part, data) in bytes.chunks(PART_BYTES).enumerate() {
            let mut line = format!("INSERT INTO {table} VALUES ({index}, {part}, ");
            // A cut can be within a character, and a blob does not mind that.
            literal(&mut line, ValueRef::Blob(data));
            line.push_str(");\n");
            sink.push(&line)?;
        }
        let whole = format!(
            "(SELECT group_concat(data, '' ORDER BY part) FROM {table} WHERE value = {index})"
        );
        Ok(format!(
            "CAST({whole} AS {})",
            if is_blob { "BLOB" } else { "TEXT" }
        ))
    }
}

fn objects(db: &Connection) -> Result<Vec<Object>> {
    let sql = "SELECT type, name, tbl_name, sql FROM sqlite_schema \
               WHERE sql IS NOT NULL ORDER BY rowid";
    let mut statement = db.prepare(sql)?;
    let objects = statement.query_map([], |row| {
        Ok(Object {
            kind: row.get(0)?,
            name: row.get(1)?,
            table: row.get(2)?,
            sql: row.get(3)?,
        })
    })?;
    Ok(objects.collect::<rusqlite::Result<_>>()?)
}

/// The kind of each table, and whether it is one without rowids.
fn kinds(db: &Connection) -> Result<HashMap<String, (String, bool)>> {
    let sql = "SELECT name, type, wr FROM pragma_table_list WHERE schema = 'main'";
    let mut statement = db.prepare(sql)?;
    let kinds = statement.query_map([], |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))))?;
    Ok(kinds.collect::<rusqlite::Result<_>>()?)
}

fn counters(db: &Connection, objects: &[Object]) -> Result<HashMap<String, i64>> {
    if !objects
        .iter()
        .any(|object| object.name == "sqlite_sequence")
    {
        return Ok(HashMap::new());
    }
    let mut statement = db.prepare("SELECT name, seq FROM sqlite_sequence")?;
    let counters = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok(counters.collect::<rusqlite::Result<_>>()?)
}

struct Column {
    name: String,
    kind: String,
    /// Its place in the primary key, from 1, or 0.
    key: i64,
    hidden: i64,
}

fn columns(db: &Connection, table: &str) -> Result<Vec<Column>> {
    let sql = "SELECT name, type, pk, hidden FROM pragma_table_xinfo(?1) ORDER BY cid";
    let mut statement = db.prepare(sql)?;
    let columns = statement.query_map([table], |row| {
        Ok(Column {
            name: row.get(0)?,
            kind: row.get(1)?,
            key: row.get(2)?,
            hidden: row.get(3)?,
        })
    })?;
    Ok(columns.collect::<rusqlite::Result<_>>()?)
}

/// An `INTEGER PRIMARY KEY` is the rowid and has no index. One with `DESC` has.
fn has_index_of_key(db: &Connection, table: &str) -> Result<bool> {
    let sql = "SELECT count(*) > 0 FROM pragma_index_list(?1) WHERE origin = 'pk'";
    Ok(db.query_row(sql, [table], |row| row.get(0))?)
}

fn is_internal(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.starts_with("sqlite_")
        || name.starts_with("_cf_")
        || celld_ltx::db::is_control_table(&name)
}

/// Whether the vec0 table `table`, in lower case, keeps data in `name`. SQLite does not
/// report all of these as shadow tables.
fn keeps_data_of(table: &str, name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    let suffix = name
        .strip_prefix(table)
        .and_then(|rest| rest.strip_prefix('_'));
    suffix.is_some_and(|suffix| {
        ["chunks", "rowids", "info", "auxiliary"].contains(&suffix)
            || ["vector_chunks", "metadatachunks", "metadatatext"]
                .iter()
                .any(|prefix| suffix.starts_with(prefix))
    })
}

/// Where an fts5 table has the text of its rows.
#[derive(Debug, PartialEq)]
enum Content {
    Own,
    Elsewhere,
    None,
}

/// What a `CREATE VIRTUAL TABLE` says behind the name of the table. SQLite has no other
/// way to ask for that, and keeps the statement as it was written.
struct Virtual<'a> {
    module: String,
    arguments: Vec<&'a str>,
}

impl<'a> Virtual<'a> {
    fn parse(sql: &'a str) -> Option<Self> {
        let mut words = Words(sql);
        // A name that is `using` is in quotes.
        words.find(|word| word.eq_ignore_ascii_case("using"))?;
        Some(Self {
            module: unquoted(words.next()?).to_ascii_lowercase(),
            arguments: words.skip(1).collect(),
        })
    }

    fn content(&self) -> Content {
        let mut depth = 0;
        let mut arguments = self.arguments.split(|word| {
            depth += match *word {
                "(" => 1,
                ")" => -1,
                _ => 0,
            };
            depth == 0 && *word == ","
        });
        // fts5 takes the beginning of the name of an option for the whole.
        let is_content = |name: &str| "content".starts_with(&name.to_ascii_lowercase());
        let value = arguments.find_map(|argument| match argument {
            [name, "=", value, ..] if is_content(name) => Some(unquoted(value)),
            _ => None,
        });
        match value.as_deref() {
            None => Content::Own,
            Some("") => Content::None,
            Some(_) => Content::Elsewhere,
        }
    }
}

/// The words of a statement: names, strings in their quotes, and single characters.
/// White space and comments are between them.
struct Words<'a>(&'a str);

impl<'a> Iterator for Words<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        loop {
            self.0 = self.0.trim_start();
            let end = match self.0.get(..2) {
                Some("--") => "\n",
                Some("/*") => "*/",
                _ => break,
            };
            self.0 = self.0[2..].split_once(end).map_or("", |(_, rest)| rest);
        }
        let first = self.0.chars().next()?;
        let in_word = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii();
        let length = match first {
            '\'' | '"' | '`' | '[' => {
                let close = if first == '[' { ']' } else { first };
                let mut from = 1;
                loop {
                    let Some(at) = self.0[from..].find(close) else {
                        break self.0.len();
                    };
                    from += at + 1;
                    // Twice is the character itself.
                    if close == ']' || !self.0[from..].starts_with(close) {
                        break from;
                    }
                    from += 1;
                }
            }
            c if in_word(c) => self.0.find(|c| !in_word(c)).unwrap_or(self.0.len()),
            c => c.len_utf8(),
        };
        let (word, rest) = self.0.split_at(length);
        self.0 = rest;
        Some(word)
    }
}

fn unquoted(word: &str) -> String {
    let close = match word.chars().next() {
        Some('[') => ']',
        Some(quote @ ('\'' | '"' | '`')) => quote,
        _ => return word.to_owned(),
    };
    let inner = word[1..].strip_suffix(close).unwrap_or(&word[1..]);
    inner.replace(&format!("{close}{close}"), &close.to_string())
}

fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The text of a value that a literal in quotes can hold. SQL ends at a zero byte.
fn plain(bytes: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(bytes).ok()?;
    (!text.contains('\0')).then_some(text)
}

/// At least the length of the literal.
fn size(value: ValueRef<'_>) -> usize {
    match value {
        ValueRef::Null | ValueRef::Integer(_) | ValueRef::Real(_) => 32,
        ValueRef::Text(bytes) => match plain(bytes) {
            Some(text) => 2 + text.len() + text.matches('\'').count(),
            None => 18 + 2 * bytes.len(),
        },
        ValueRef::Blob(bytes) => 3 + 2 * bytes.len(),
    }
}

/// Append the literal that reads back as exactly this value.
fn literal(line: &mut String, value: ValueRef<'_>) {
    let hex = |line: &mut String, bytes: &[u8]| {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        line.push_str("X'");
        for byte in bytes {
            line.push(DIGITS[usize::from(byte >> 4)].into());
            line.push(DIGITS[usize::from(byte & 15)].into());
        }
        line.push('\'');
    };
    match value {
        ValueRef::Null => line.push_str("NULL"),
        ValueRef::Integer(number) => write!(line, "{number}").unwrap(),
        // SQLite stores no NaN.
        ValueRef::Real(number) if number.is_infinite() => {
            line.push_str(if number > 0.0 { "9e999" } else { "-9e999" });
        }
        ValueRef::Real(number) => write!(line, "{number:?}").unwrap(),
        ValueRef::Text(bytes) => match plain(bytes) {
            Some(plain) => line.push_str(&text(plain)),
            None => {
                line.push_str("CAST(");
                hex(line, bytes);
                line.push_str(" AS TEXT)");
            }
        },
        ValueRef::Blob(bytes) => hex(line, bytes),
    }
}

#[cfg(test)]
#[path = "export_tests.rs"]
mod tests;
