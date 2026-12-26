// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `meta.changes` of D1: the rows that a statement and its triggers changed.

mod support;

use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"changes", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, { DB }) {
    const statements = STATEMENTS;
    const one = [];
    for (const sql of statements) {
      const { meta } = await DB.prepare(sql).run();
      one.push([meta.changes, meta.rows_written]);
    }
    await DB.batch(["child", "parent", "log", "first"].map((name) => DB.prepare(`DROP TABLE ${name}`)));
    const batch = await DB.batch(statements.map((sql) => DB.prepare(sql)));
    return Response.json({ one, batch: batch.map(({ meta }) => [meta.changes, meta.rows_written]) });
  },
};
"#;

/// Each statement and what D1 of Cloudflare counts for it: the difference of
/// `total_changes()`, as miniflare takes it. `changes()` stays at the number of an
/// earlier write when a statement writes no row, and leaves out what a trigger or
/// a foreign key does.
const STATEMENTS: &[(&str, u64)] = &[
    ("CREATE TABLE first (a)", 0),
    ("INSERT INTO first VALUES (1), (2), (3)", 3),
    ("CREATE TABLE second (a)", 0),
    ("CREATE INDEX by_a ON first (a)", 0),
    ("ALTER TABLE second ADD COLUMN b", 0),
    ("DROP TABLE second", 0),
    ("CREATE TABLE log (a)", 0),
    (
        "CREATE TRIGGER copies AFTER INSERT ON first \
         BEGIN INSERT INTO log VALUES (1), (2); END",
        0,
    ),
    ("INSERT INTO first VALUES (4)", 3),
    ("CREATE TABLE parent (id INTEGER PRIMARY KEY)", 0),
    (
        "CREATE TABLE child (parent REFERENCES parent ON DELETE CASCADE)",
        0,
    ),
    ("INSERT INTO parent VALUES (1)", 1),
    ("INSERT INTO child VALUES (1), (1)", 2),
    ("DELETE FROM parent", 3),
    ("UPDATE first SET a = 1 WHERE a = 99", 0),
    ("INSERT OR IGNORE INTO parent VALUES (7)", 1),
    ("INSERT OR IGNORE INTO parent VALUES (7)", 0),
    ("INSERT INTO parent VALUES (8) RETURNING id", 1),
    ("SELECT * FROM first", 0),
    ("REINDEX", 0),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changes_counts_the_rows_of_its_own_statement() {
    let statements: Vec<&str> = STATEMENTS.iter().map(|(sql, _)| *sql).collect();
    let worker = WORKER.replace("STATEMENTS", &json!(statements).to_string());
    let dev = Dev::start(CONFIG, &worker, &[]).await;
    let (status, body) = dev.get("/").await;
    assert_eq!(status, 200, "{body}\n{}", dev.log());
    let counted: Value = serde_json::from_str(&body).unwrap();
    let wrong = |way: &str| -> Vec<String> {
        (STATEMENTS.iter().zip(counted[way].as_array().unwrap()))
            .filter(|((_, wanted), counted)| **counted != json!([wanted, wanted]))
            .map(|((sql, wanted), counted)| format!("{sql}: {counted}, not {wanted}"))
            .collect()
    };
    assert_eq!(wrong("one"), Vec::<String>::new());
    assert_eq!(wrong("batch"), Vec::<String>::new());
}

/// FTS5 writes three rows of its own tables with the row, and four more at the commit.
/// workerd reads the counter before the commit, and so does a batch here. A statement on
/// its own commits before it ends, which docs/cloudflare-compat.md names as a difference.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changes_of_an_fts5_table_have_the_rows_of_its_index() {
    let worker = r#"
export default {
  async fetch(request, { DB }) {
    const insert = DB.prepare("INSERT INTO words VALUES ('a')");
    await DB.exec("CREATE VIRTUAL TABLE words USING fts5 (word)");
    const one = await insert.run();
    const batch = await DB.batch([insert, insert]);
    return Response.json([one, ...batch].map(({ meta }) => meta.changes));
  },
};
"#;
    let dev = Dev::start(CONFIG, worker, &[]).await;
    let (status, body) = dev.get("/").await;
    assert_eq!((status, body.as_str()), (200, "[7,3,3]"), "{}", dev.log());
}
