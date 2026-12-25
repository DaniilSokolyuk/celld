// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The statements of an SQL file that arrives in pieces.
//!
//! A statement ends where `sqlite3_complete` says so. That function reads its text from
//! the beginning on each call, so this is its table (`complete.c`), one byte at a time.
//! Only the statement that is not complete yet is in memory.

use Token::*;

#[derive(Clone, Copy, PartialEq)]
enum Token {
    Semi,
    Space,
    Other,
    Explain,
    Create,
    Temp,
    Trigger,
    End,
}

/// Between two statements, and before the first.
const START: u8 = 1;
/// The next state for each state and token. A trigger ends with `; END ;`.
const NEXT: [[u8; 8]; 8] = [
    [1, 0, 2, 3, 4, 2, 2, 2],
    [1, 1, 2, 3, 4, 2, 2, 2],
    [1, 2, 2, 2, 2, 2, 2, 2],
    [1, 3, 3, 2, 4, 2, 2, 2],
    [1, 4, 2, 2, 2, 4, 5, 2],
    [6, 5, 5, 5, 5, 5, 5, 5],
    [6, 6, 5, 5, 5, 5, 5, 7],
    [1, 7, 5, 5, 5, 5, 5, 5],
];

/// What the bytes before the next one opened.
#[derive(Clone, Copy, PartialEq)]
enum Inside {
    Nothing,
    /// A word, which begins at this byte of the statement.
    Word(usize),
    /// A text or a name, up to this byte.
    Quoted(u8),
    LineComment,
    /// `true` after a `*`.
    BlockComment(bool),
    /// After a `-` or a `/`, which can begin a comment.
    Maybe(u8),
}

#[derive(Debug, PartialEq)]
pub enum Broken {
    TooLong {
        line: u64,
        limit: usize,
    },
    NotText {
        line: u64,
    },
    /// SQLite would take the text before it for the whole statement.
    Nul {
        line: u64,
    },
}

impl std::fmt::Display for Broken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Broken::TooLong { line, limit } => {
                write!(
                    f,
                    "the statement at line {line} is longer than {limit} bytes"
                )
            }
            Broken::NotText { line } => write!(f, "the statement at line {line} is not UTF-8"),
            Broken::Nul { line } => write!(f, "the statement at line {line} has a NUL byte"),
        }
    }
}

impl std::error::Error for Broken {}

pub struct Statements {
    limit: usize,
    text: Vec<u8>,
    state: u8,
    inside: Inside,
    /// The lines before the next byte, and before the statement.
    line: u64,
    began: u64,
}

impl Statements {
    /// `limit` is the most bytes that one statement may have.
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            text: Vec::new(),
            state: START,
            inside: Inside::Nothing,
            line: 1,
            began: 1,
        }
    }

    /// Give each statement that ends in `piece` to `run`, with the line that it begins
    /// at. The first error ends it.
    pub fn push<E: From<Broken>>(
        &mut self,
        piece: &[u8],
        mut run: impl FnMut(&str, u64) -> Result<(), E>,
    ) -> Result<(), E> {
        for &byte in piece {
            if byte == 0 {
                return Err(Broken::Nul { line: self.began }.into());
            }
            // Space and comments before a statement are no part of it.
            let ends = self.take(byte);
            if self.is_between() {
                self.text.clear();
                self.began = self.line + u64::from(byte == b'\n');
            } else if self.text.len() > self.limit {
                let (line, limit) = (self.began, self.limit);
                return Err(Broken::TooLong { line, limit }.into());
            }
            self.line += u64::from(byte == b'\n');
            if ends {
                self.give(&mut run)?;
            }
        }
        Ok(())
    }

    /// The file is over. The last statement needs no semicolon.
    pub fn finish<E: From<Broken>>(
        mut self,
        mut run: impl FnMut(&str, u64) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Inside::Word(from) = self.inside {
            self.word(from, self.text.len());
        }
        let begun = self.state != START || matches!(self.inside, Inside::Maybe(_));
        match begun {
            true => self.give(&mut run),
            false => Ok(()),
        }
    }

    fn give<E: From<Broken>>(
        &mut self,
        run: &mut impl FnMut(&str, u64) -> Result<(), E>,
    ) -> Result<(), E> {
        let line = self.began;
        let text = std::str::from_utf8(&self.text).map_err(|_| Broken::NotText { line })?;
        run(text, line)?;
        self.text.clear();
        self.began = self.line;
        Ok(())
    }

    /// Nothing of the next statement has come yet.
    fn is_between(&self) -> bool {
        let opened = matches!(
            self.inside,
            Inside::Word(_) | Inside::Quoted(_) | Inside::Maybe(_)
        );
        self.state == START && !opened && self.text.last() != Some(&b';')
    }

    fn token(&mut self, token: Token) {
        self.state = NEXT[self.state as usize][token as usize];
    }

    fn word(&mut self, from: usize, to: usize) {
        let word = &self.text[from..to];
        let is = |name: &str| word.eq_ignore_ascii_case(name.as_bytes());
        let token = match () {
            () if is("create") => Create,
            () if is("trigger") => Trigger,
            () if is("temp") || is("temporary") => Temp,
            () if is("end") => End,
            () if is("explain") => Explain,
            () => Other,
        };
        self.token(token);
    }

    /// Whether a statement ends with this byte.
    fn take(&mut self, byte: u8) -> bool {
        let at = self.text.len();
        self.text.push(byte);
        match self.inside {
            Inside::Quoted(end) => {
                if byte == end {
                    self.inside = Inside::Nothing;
                    self.token(Other);
                }
                return false;
            }
            Inside::LineComment => {
                if byte == b'\n' {
                    self.inside = Inside::Nothing;
                    self.token(Space);
                }
                return false;
            }
            Inside::BlockComment(star) => {
                self.inside = Inside::BlockComment(byte == b'*');
                if star && byte == b'/' {
                    self.inside = Inside::Nothing;
                    self.token(Space);
                }
                return false;
            }
            Inside::Maybe(first) => {
                match (first, byte) {
                    (b'-', b'-') => self.inside = Inside::LineComment,
                    (b'/', b'*') => self.inside = Inside::BlockComment(false),
                    _ => self.token(Other),
                }
                if self.inside != Inside::Maybe(first) {
                    return false;
                }
            }
            Inside::Word(from) => {
                if is_word(byte) {
                    return false;
                }
                self.word(from, at);
            }
            Inside::Nothing => {}
        }
        self.inside = Inside::Nothing;
        match byte {
            b';' => {
                let begun = self.state != START;
                self.token(Semi);
                if !begun {
                    // A semicolon alone is no statement.
                    self.text.clear();
                }
                return begun && self.state == START;
            }
            b' ' | b'\r' | b'\t' | b'\n' | b'\x0c' => self.token(Space),
            b'-' | b'/' => self.inside = Inside::Maybe(byte),
            b'[' => self.inside = Inside::Quoted(b']'),
            b'`' | b'"' | b'\'' => self.inside = Inside::Quoted(byte),
            _ if is_word(byte) => self.inside = Inside::Word(at),
            _ => self.token(Other),
        }
        false
    }
}

/// `IdChar` of SQLite.
fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$' | 0x80..)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(sql: &[u8], piece: usize) -> Result<Vec<(String, u64)>, Broken> {
        let mut found = Vec::new();
        let mut statements = Statements::new(1000);
        let mut run = |text: &str, line| {
            found.push((text.to_string(), line));
            Ok::<_, Broken>(())
        };
        for piece in sql.chunks(piece) {
            statements.push(piece, &mut run)?;
        }
        statements.finish(run)?;
        Ok(found)
    }

    fn complete(sql: &str) -> bool {
        let sql = std::ffi::CString::new(sql).unwrap();
        // SAFETY: the text ends with a NUL and lives through the call.
        unsafe { rusqlite::ffi::sqlite3_complete(sql.as_ptr()) != 0 }
    }

    /// Where SQLite sees the end of each statement, asked after each byte.
    fn by_sqlite(sql: &str) -> Vec<String> {
        let mut found = Vec::new();
        let mut from = 0;
        for (at, _) in sql.match_indices(';') {
            // `;` alone and a comment are complete for it too.
            if complete(&sql[from..=at]) {
                found.push(sql[from..=at].to_string());
                from = at + 1;
            }
        }
        found
    }

    const FILE: &str = "-- a dump; with a comment\n\
        CREATE TABLE a (x TEXT, \"semi;colon\" INT);;\n\
        INSERT INTO a VALUES ('it''s; -- no comment', 1 - -2);\n\
        /* a ; * / comment **/ INSERT INTO a VALUES ('/*', 4/2);\n\
        CREATE TEMP TRIGGER t AFTER INSERT ON a BEGIN\n\
          UPDATE a SET x = 'END;' ; -- END;\n\
          SELECT CASE 1 WHEN 1 THEN 2 END;\n\
        END;\n\
        create /* ; */ trigger [u;v] after delete on a begin delete from a; end ;\n\
        SELECT end FROM `b;c`; INSERT INTO a VALUES ('ж;', 2);\n\
        SELECT 1";

    #[test]
    fn a_file_is_cut_where_sqlite_ends_its_statements() {
        let whole = cut(FILE.as_bytes(), FILE.len()).unwrap();
        for piece in 1..60 {
            assert_eq!(cut(FILE.as_bytes(), piece).unwrap(), whole, "{piece}");
        }
        let lines: Vec<u64> = whole.iter().map(|(_, line)| *line).collect();
        assert_eq!(lines, [2, 3, 4, 5, 9, 10, 10, 11]);
        let mut ours: Vec<&str> = whole.iter().map(|(text, _)| text.as_str()).collect();
        assert_eq!(ours.pop(), Some("SELECT 1"));
        let theirs = by_sqlite(FILE);
        let theirs = theirs.iter().filter(|text| text.as_str() != ";");
        for (ours, theirs) in ours.iter().zip(theirs.clone()) {
            assert!(theirs.ends_with(ours), "{ours} / {theirs}");
        }
        assert_eq!(ours.len(), theirs.count());
    }

    /// Every short text of these parts ends for us exactly when it does for SQLite.
    #[test]
    fn short_texts_end_as_they_do_for_sqlite() {
        let parts = [
            "create", "temp", "trigger", "end", "explain", "x", ";", " ", "'", "--", "\n", "/*",
            "*/", "-", "/", "[", "]",
        ];
        let mut texts = vec![String::new()];
        for _ in 0..4 {
            let longer = (texts.iter()).flat_map(|text| parts.map(|part| format!("{text}{part}")));
            texts = longer.collect();
            for text in &texts {
                // One more semicolon, so that each text has an end to find.
                let text = format!("{text};");
                let theirs: Vec<String> = by_sqlite(&text);
                let mut ours = Vec::new();
                let mut statements = Statements::new(1000);
                let run = |found: &str, _| {
                    ours.push(found.to_string());
                    Ok::<_, Broken>(())
                };
                statements.push(text.as_bytes(), run).unwrap();
                let begun = |text: &&String| !is_empty(text);
                let theirs: Vec<&String> = theirs.iter().filter(begun).collect();
                assert_eq!(ours.len(), theirs.len(), "{text:?}: {ours:?} / {theirs:?}");
                for (ours, theirs) in ours.iter().zip(theirs) {
                    assert!(theirs.ends_with(ours.as_str()), "{text:?}");
                }
            }
        }
    }

    /// SQLite finds no statement in it.
    fn is_empty(sql: &str) -> bool {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        let sql = std::ffi::CString::new(sql).unwrap();
        let mut statement = std::ptr::null_mut();
        // SAFETY: the connection and the text live through the call. A statement that
        // was made is finalized.
        unsafe {
            let result = rusqlite::ffi::sqlite3_prepare_v2(
                db.handle(),
                sql.as_ptr(),
                -1,
                &mut statement,
                std::ptr::null_mut(),
            );
            let empty = result == rusqlite::ffi::SQLITE_OK && statement.is_null();
            rusqlite::ffi::sqlite3_finalize(statement);
            empty
        }
    }

    #[test]
    fn a_broken_file_names_the_line() {
        let long = format!("SELECT 1;\n\nSELECT '{}", "x".repeat(2000));
        let too_long = Broken::TooLong {
            line: 3,
            limit: 1000,
        };
        assert_eq!(cut(long.as_bytes(), 7), Err(too_long));
        assert_eq!(cut(b"\nSELECT \0;", 3), Err(Broken::Nul { line: 2 }));
        assert_eq!(
            cut(b"\nSELECT '\xff';", 3),
            Err(Broken::NotText { line: 2 })
        );
        // The limit is of a statement and not of what is between two.
        let comment = format!("SELECT 1;{}\nSELECT 2;", " ".repeat(3000));
        assert_eq!(cut(comment.as_bytes(), 9).unwrap().len(), 2);
        assert_eq!(cut(b" ;; -- nothing", 4), Ok(vec![]));
    }
}
