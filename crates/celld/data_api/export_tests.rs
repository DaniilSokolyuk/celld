// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The cases of `d1_export.rs` of anolilab/celld (aa242d6), and those of a row that is
//! too long for one statement.

use super::*;

const SCHEMA: &str = r#"
    CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT, score REAL, raw BLOB);
    CREATE TABLE tags (id INTEGER PRIMARY KEY, note REFERENCES notes(id), tag TEXT);
    CREATE TABLE loose (a, b);
    CREATE TABLE falling (id INTEGER PRIMARY KEY DESC, a);
    CREATE TABLE taken (rowid TEXT, oid TEXT);
    CREATE TABLE keyed (k TEXT, n INTEGER, PRIMARY KEY (k, n)) WITHOUT ROWID;
    CREATE TABLE area (
        w INTEGER, h INTEGER,
        virt INTEGER GENERATED ALWAYS AS (w * h) VIRTUAL,
        stored INTEGER GENERATED ALWAYS AS (w + h) STORED
    );
    CREATE TABLE "odd ""name" ("col ""x" TEXT);
    CREATE TABLE egg (id INTEGER PRIMARY KEY, hen REFERENCES hen(id));
    CREATE TABLE hen (id INTEGER PRIMARY KEY, egg REFERENCES egg(id));
    CREATE VIRTUAL TABLE docs USING fts5(title, body);
    CREATE TABLE articles (id INTEGER PRIMARY KEY, headline TEXT);
    CREATE VIRTUAL TABLE articles_fts USING fts5(headline, content='articles', content_rowid='id');
    CREATE VIRTUAL TABLE docs_vocab USING fts5vocab(docs, row);
    CREATE VIRTUAL TABLE bare USING fts5(a, content='');
    CREATE VIRTUAL TABLE vecs USING vec0(embedding float[3]);
    CREATE VIRTUAL TABLE named USING vec0(id TEXT PRIMARY KEY, embedding float[2], +note TEXT);
    CREATE INDEX notes_body ON notes (body);
    CREATE VIEW note_bodies AS SELECT id, body FROM notes;
    CREATE TRIGGER of_view INSTEAD OF INSERT ON note_bodies BEGIN SELECT 1; END;
"#;

const ROWS: &str = r#"
    INSERT INTO notes (body, score, raw) VALUES
        ('it''s', 1.5, X'00ff10'), ('line' || char(10) || 'two', -0.0, NULL),
        (NULL, 1e300, X''), ('', -9e999, NULL), ('gone', 9e999, NULL);
    DELETE FROM notes WHERE body = 'gone';
    INSERT INTO tags VALUES (1, 1, 'a'), (2, 2, 'b');
    INSERT INTO loose VALUES ('x', 9223372036854775807), ('y', 2), (1.0, 0.1),
        (CAST(X'6100620063' AS TEXT), 9007199254740993), (CAST(X'fffe41' AS TEXT), -9223372036854775808);
    DELETE FROM loose WHERE a = 'y';
    INSERT INTO falling (rowid, id, a) VALUES (7, 1, 'a'), (3, 2, 'b');
    INSERT INTO taken VALUES ('mine', 'too');
    INSERT INTO keyed VALUES ('b', 2), ('a', 9), ('a', 1);
    INSERT INTO area (w, h) VALUES (3, 4), (5, 6);
    INSERT INTO "odd ""name" VALUES ('q');
    INSERT INTO egg VALUES (1, NULL); INSERT INTO hen VALUES (1, 1); UPDATE egg SET hen = 1;
    INSERT INTO docs VALUES ('Moby', 'call me ishmael'), ('Emma', 'woodhouse');
    INSERT INTO articles VALUES (7, 'rust wins'), (9, 'go loses');
    INSERT INTO articles_fts(articles_fts) VALUES ('rebuild');
    INSERT INTO bare (rowid, a) VALUES (1, 'x');
    INSERT INTO vecs (rowid, embedding) VALUES (1, '[1,0,0]'), (2, '[0,1,0]'), (5, '[0,0,1]');
    DELETE FROM vecs WHERE rowid = 2;
    INSERT INTO named VALUES ('b', '[1,2]', 'hi'), ('a', '[3,4]', NULL);
    CREATE TRIGGER notes_tag AFTER INSERT ON notes BEGIN
        INSERT INTO tags (note, tag) VALUES (new.id, 'auto');
    END;
"#;

/// An empty database as a cell opens one.
fn empty() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    crate::storage::register_vec0_extension(&db).unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    db
}

fn full() -> Connection {
    let db = empty();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch(ROWS).unwrap();
    db
}

impl Sink for String {
    fn push(&mut self, text: &str) -> Result<()> {
        assert!(text.len() < 100_000, "{} bytes", text.len());
        assert!(text.ends_with('\n'));
        self.push_str(text);
        Ok(())
    }
}

fn export(db: &Connection, options: &Options) -> Result<String> {
    db.execute_batch("BEGIN").unwrap();
    let mut sql = String::new();
    let written = Plan::read(db, options).and_then(|plan| plan.write(db, &mut sql));
    db.execute_batch("ROLLBACK").unwrap();
    written.map(|_| sql)
}

fn options(tables: &[&str], schema: bool, data: bool) -> Options {
    Options {
        tables: tables.iter().map(|table| (*table).to_owned()).collect(),
        schema,
        data,
    }
}

fn whole(db: &Connection) -> String {
    export(db, &options(&[], true, true)).unwrap()
}

/// Run a file in one transaction, as an import does.
fn load(db: &Connection, sql: &str) {
    let done = db.execute_batch(&format!("BEGIN;\n{sql}COMMIT;"));
    done.unwrap_or_else(|error| panic!("{error}\n{sql}"));
}

/// Each value with its type and its bytes.
fn rows(db: &Connection, sql: &str) -> Vec<String> {
    let mut statement = db.prepare(sql).unwrap();
    let width = statement.column_count();
    let rows = statement.query_map([], |row| {
        let values = (0..width).map(|index| Ok(format!("{:?}", row.get_ref(index)?)));
        Ok(values.collect::<rusqlite::Result<Vec<_>>>()?.join(" "))
    });
    rows.unwrap().map(rusqlite::Result::unwrap).collect()
}

#[test]
fn the_file_builds_an_equal_database() {
    let source = full();
    let sql = whole(&source);
    let copy = empty();
    load(&copy, &sql);
    assert_eq!(whole(&copy), sql);
    for sql in [
        "SELECT * FROM notes",
        "SELECT rowid, * FROM loose",
        "SELECT rowid, * FROM falling",
        "SELECT _rowid_, * FROM taken",
        "SELECT * FROM keyed",
        "SELECT * FROM area",
        "SELECT * FROM \"odd \"\"name\"",
        "SELECT * FROM tags",
        "SELECT * FROM egg, hen",
        "SELECT * FROM sqlite_sequence",
        "SELECT rowid, * FROM docs WHERE docs MATCH 'ishmael'",
        "SELECT rowid, * FROM articles_fts WHERE articles_fts MATCH 'rust'",
        "SELECT rowid, embedding FROM vecs",
        "SELECT id, embedding, note FROM named ORDER BY id",
        "SELECT * FROM note_bodies",
        "SELECT type, name FROM sqlite_schema ORDER BY name",
    ] {
        assert_eq!(rows(&copy, sql), rows(&source, sql), "{sql}");
        assert!(!rows(&copy, sql).is_empty(), "{sql}");
    }
}

#[test]
fn a_row_that_no_statement_can_hold_comes_in_parts() {
    let schema = "CREATE TABLE big (id INTEGER PRIMARY KEY, a TEXT UNIQUE CHECK (length(a) > 9),
                                     b BLOB NOT NULL, c, d);
                  CREATE TABLE celld_export_parts (x);
                  CREATE VIRTUAL TABLE pages USING fts5(body);";
    let source = empty();
    source.execute_batch(schema).unwrap();
    let insert = "INSERT INTO big (a, b, c, d) VALUES (?1, ?2, ?3, ?4)";
    // Characters of two bytes, so that a part ends within one, and quotes.
    let text = "ä'".repeat(400_000);
    let bytes: Vec<u8> = (0..1_000_000_u32).map(|n| (n % 251) as u8).collect();
    source
        .execute(insert, (&text, &bytes, 1.5, "a\0b".repeat(50_000)))
        .unwrap();
    source
        .execute(insert, ("0123456789", [0_u8; 0], 1, "'".repeat(97_000)))
        .unwrap();
    source
        .execute("INSERT INTO pages VALUES (?1)", ["word ".repeat(60_000)])
        .unwrap();
    let sql = whole(&source);
    let copy = empty();
    load(&copy, &sql);
    assert!(whole(&copy) == sql);
    let same = |sql| rows(&copy, sql) == rows(&source, sql);
    assert!(same("SELECT * FROM big") && same("SELECT * FROM pages"));
    assert!(same("SELECT name FROM sqlite_schema ORDER BY name"));
}

/// SQLite reads a decimal number by itself, and not as Rust does.
#[test]
fn every_number_reads_back() {
    let source = empty();
    source.execute_batch("CREATE TABLE n (x)").unwrap();
    let mut bits = 0x9e37_79b9_7f4a_7c15_u64;
    let mut insert = source.prepare("INSERT INTO n VALUES (?1)").unwrap();
    for _ in 0..50_000 {
        bits ^= bits << 13;
        bits ^= bits >> 7;
        bits ^= bits << 17;
        let number = f64::from_bits(bits);
        if number.is_finite() {
            insert.execute([number]).unwrap();
        }
    }
    for number in [
        f64::MIN_POSITIVE,
        f64::MAX,
        5e-324,
        0.1 + 0.2,
        1e21,
        123_456_789.0,
    ] {
        insert.execute([number]).unwrap();
    }
    let copy = empty();
    load(&copy, &whole(&source));
    let sql = "SELECT x FROM n ORDER BY rowid";
    let (before, after) = (rows(&source, sql), rows(&copy, sql));
    let wrong: Vec<_> = before.iter().zip(&after).filter(|(a, b)| a != b).collect();
    assert!(
        wrong.is_empty(),
        "{} differ: {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(5)]
    );
}

#[test]
fn a_choice_of_tables_takes_their_indexes_and_triggers_along() {
    let source = full();
    let sql = export(&source, &options(&["NOTES"], true, true)).unwrap();
    assert!(sql.contains("CREATE INDEX notes_body") && sql.contains("CREATE TRIGGER notes_tag"));
    assert!(
        !sql.contains("CREATE VIEW") && !sql.contains("CREATE TABLE tags"),
        "{sql}"
    );

    let schema = export(&source, &options(&[], true, false)).unwrap();
    assert!(
        !schema.contains("INSERT INTO \"") && !schema.contains("PRAGMA"),
        "{schema}"
    );
    load(&empty(), &schema);
    let data = export(&source, &options(&["notes"], false, true)).unwrap();
    assert!(
        !data.contains("CREATE") && data.contains("INSERT INTO \"notes\""),
        "{data}"
    );
}

#[test]
fn what_is_not_there_is_refused() {
    let source = full();
    source.execute_batch("CREATE TABLE _cf_KV (k)").unwrap();
    assert!(!whole(&source).contains("_cf_KV"));
    for name in [
        "missing",
        "_cf_KV",
        "sqlite_sequence",
        "docs_data",
        "vecs_rowids",
    ] {
        let refused = export(&source, &options(&["notes", name], true, true));
        let Err(Error::Refused(error)) = refused else {
            panic!("{name}: {refused:?}");
        };
        assert!(error.starts_with(&format!(
            "no such table: {name}; the tables are: notes, tags"
        )));
        assert!(
            !error.contains("rowids,") && !error.contains("docs_data,"),
            "{error}"
        );
    }
    let nothing = export(&source, &options(&[], false, false));
    assert!(matches!(nothing, Err(Error::Refused(_))));
}

/// SQLite keeps the text of a virtual table as it was written.
#[test]
fn a_virtual_table_is_known_however_it_is_written() {
    for (create, comment) in [
        ("fts\nUSING fts5(a, content='')", true),
        ("fts\tuSiNg\tfts5(a, content='')", true),
        (
            "fts/* using x( */USING -- a word\n fts5 (a, content='')",
            true,
        ),
        ("[a using vec0(] USING \"fts5\"(a, content='')", true),
        ("'it''s (' USING fts5(a, /* first */ content = \"\" )", true),
        ("fts USING fts5(a, cont='')", true),
        ("fts\nUSING fts5(a, content='src')", false),
        (
            "\"x using y(\" USING fts5(a, content=[src], content_rowid=id)",
            false,
        ),
    ] {
        let source = empty();
        source
            .execute_batch("CREATE TABLE src (id INTEGER PRIMARY KEY, a)")
            .unwrap();
        source
            .execute_batch("INSERT INTO src VALUES (1, 'word')")
            .unwrap();
        let sql = format!("CREATE VIRTUAL TABLE {create}");
        source.execute_batch(&sql).unwrap();
        let name = "SELECT name FROM pragma_table_list WHERE type = 'virtual'";
        let name: String = source.query_row(name, [], |row| row.get(0)).unwrap();
        let name = identifier(&name);
        let insert = format!("INSERT INTO {name}(rowid, a) VALUES (1, 'word')");
        source.execute_batch(&insert).unwrap();

        let sql = whole(&source);
        assert_eq!(
            sql.contains("does not store them"),
            comment,
            "{create}: {sql}"
        );
        assert_eq!(
            sql.contains("VALUES('rebuild')"),
            !comment,
            "{create}: {sql}"
        );
        assert!(
            !sql.contains(&format!("INSERT INTO {name} (")),
            "{create}: {sql}"
        );
        load(&empty(), &sql);
    }
    for create in [
        "vecs\nUSING vec0",
        "vecs\tUSING/**/vec0",
        "[vecs using x] USING [vec0]",
    ] {
        let source = empty();
        let sql =
            format!("CREATE VIRTUAL TABLE {create}(embedding float[2], kind TEXT, +note TEXT)");
        source.execute_batch(&sql).unwrap();
        let name = "SELECT name FROM pragma_table_list WHERE type = 'virtual'";
        let name: String = source.query_row(name, [], |row| row.get(0)).unwrap();
        let name = identifier(&name);
        let insert =
            format!("INSERT INTO {name}(embedding, kind, note) VALUES ('[1,2]', 'a text for a column', 'n')");
        source.execute_batch(&insert).unwrap();
        let sql = whole(&source);
        assert_eq!(sql.matches("CREATE").count(), 1, "{create}: {sql}");
        let copy = empty();
        load(&copy, &sql);
        assert_eq!(whole(&copy), sql);
    }
}

#[test]
fn the_place_of_the_text_of_an_fts5_table() {
    for (options, place) in [
        ("a, b", Content::Own),
        ("a, content='src', content_rowid='id'", Content::Elsewhere),
        ("a, content = \"\"", Content::None),
        ("a, content='', contentless_delete=1", Content::None),
        ("a, tokenize='porter unicode61'", Content::Own),
        (
            "a, tokenize=\"trigram ',content='\", content=x",
            Content::Elsewhere,
        ),
        ("a, content_rowid='id'", Content::Own),
    ] {
        let sql = format!("CREATE VIRTUAL TABLE \"t(content='',\" USING fts5({options})");
        assert_eq!(Virtual::parse(&sql).unwrap().content(), place, "{sql}");
    }
}

/// The numbers of the rows have gaps, and each index finds its rows by them. The names of
/// ordinary tables begin like those that belong to a virtual one.
#[test]
fn a_search_finds_the_rows_of_a_copy() {
    let source = empty();
    source
        .execute_batch(
            "CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT);
             INSERT INTO docs VALUES ('a', 'red apple'), ('b', 'green pear'), ('c', 'blue plum');
             DELETE FROM docs WHERE id = 'a';
             CREATE VIEW shown AS SELECT rowid AS n, body FROM docs;
             CREATE VIRTUAL TABLE over USING fts5(body, content='docs');
             INSERT INTO over(over) VALUES ('rebuild');
             CREATE VIRTUAL TABLE seen USING fts5(body, content='shown', content_rowid='n');
             INSERT INTO seen(seen) VALUES ('rebuild');
             CREATE VIRTUAL TABLE own USING fts5(body, tag UNINDEXED);
             INSERT INTO own (rowid, body, tag) SELECT rowid, body, 'it''s' FROM docs;
             CREATE TABLE own_mine (a); INSERT INTO own_mine VALUES ('kept');
             CREATE VIRTUAL TABLE \"notes using\" USING fts5(a);
             CREATE TABLE \"notes using_datas\" (a);
             INSERT INTO \"notes using_datas\" VALUES ('too');",
        )
        .unwrap();
    let copy = empty();
    load(&copy, &whole(&source));
    for sql in [
        "SELECT rowid, body FROM over WHERE over MATCH 'pear'",
        "SELECT rowid, body FROM seen WHERE seen MATCH 'plum'",
        "SELECT docs.id, own.tag FROM own JOIN docs ON docs.rowid = own.rowid WHERE own MATCH 'pear'",
        "SELECT a FROM own_mine",
        "SELECT a FROM \"notes using_datas\"",
    ] {
        assert_eq!(rows(&copy, sql).len(), 1, "{sql}");
        assert_eq!(rows(&copy, sql), rows(&source, sql), "{sql}");
    }
}

/// Text in the schema that looks like the end of a statement, and an order of tables that
/// no list of parents and children can have.
#[test]
fn a_schema_comes_back_as_it_was_written() {
    let source = empty();
    source
        .execute_batch(
            "CREATE TABLE me (id INTEGER PRIMARY KEY, up REFERENCES me(id));
             CREATE TABLE child (p REFERENCES later(id), /* a; comment */ t DEFAULT 'x; END;');
             CREATE TABLE later (id INTEGER PRIMARY KEY, c TEXT CHECK (c <> ';')) STRICT;
             CREATE UNIQUE INDEX \"an; index\" ON later (lower(c)) WHERE c IS NOT NULL;
             CREATE TRIGGER t AFTER INSERT ON later BEGIN
                 -- a comment; with END;
                 UPDATE later SET c = CASE WHEN new.c = 'a' THEN 'b;' ELSE new.c END WHERE id = new.id;
             END;
             INSERT INTO me VALUES (1, NULL), (2, 1); UPDATE me SET up = 2 WHERE id = 1;
             INSERT INTO later VALUES (3, 'a'); INSERT INTO child (p) VALUES (3);",
        )
        .unwrap();
    let sql = whole(&source);
    let copy = empty();
    load(&copy, &sql);
    assert_eq!(whole(&copy), sql);
    let schema = "SELECT type, name, sql FROM sqlite_schema ORDER BY name";
    assert_eq!(rows(&copy, schema), rows(&source, schema));
    // The trigger did not run a second time.
    assert_eq!(
        rows(&copy, "SELECT c FROM later"),
        rows(&source, "SELECT c FROM later")
    );
    assert_eq!(rows(&copy, "SELECT * FROM me, child").len(), 2);
}
