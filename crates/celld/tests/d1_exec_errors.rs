// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! What `exec()` of D1 says of a statement that fails.

mod support;

use serde_json::json;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"errors", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, { DB }) {
    await DB.exec("CREATE TABLE kept (a UNIQUE)");
    const errors = [];
    for (const sql of STATEMENTS) {
      try {
        await DB.exec(sql);
        errors.push("no error");
      } catch (error) {
        const { message, cause } = error;
        errors.push(message === "D1_EXEC_ERROR: " + cause.message ? cause.message : [message, cause.message]);
      }
    }
    const rows = await DB.prepare("SELECT count(*) AS rows FROM kept").first("rows");
    const whole = await DB.exec("SELECT 1; SELECT 2 -- the end");
    return Response.json({ errors, rows, count: whole.count });
  },
};
"#;

const CUT: &str = "the SQL ends in an incomplete statement, which did not run: terminate \
                   the last statement with a semicolon, or close an open quote";

/// The SQL, the line that the error names, and what it says. The form is that of
/// workerd (`exec` in d1-api.ts): "Error in line N: <line>: <message>".
const ERRORS: &[(&str, &str, &str)] = &[
    // The last statement has no semicolon, which is no reason to call it cut.
    (
        "INSERT INTO no_such VALUES (1)",
        "1: INSERT INTO no_such VALUES (1)",
        "no such table: no_such",
    ),
    (
        "INSERT INTO no_such VALUES (1);",
        "1: INSERT INTO no_such VALUES (1);",
        "no such table: no_such",
    ),
    ("SELEC 1", "1: SELEC 1", "near \"SELEC\": syntax error"),
    (
        "SELECT 1 FROM no_such; SELECT 1",
        "1: SELECT 1 FROM no_such; SELECT 1",
        "no such table: no_such",
    ),
    (
        "INSERT INTO kept VALUES ('ä');\nSELECT 1;\nSELECT no_column\n  FROM kept",
        "3: SELECT no_column",
        "no such column: no_column",
    ),
    // Counted without the empty lines before the SQL, as Cloudflare does.
    (
        "\n\n  SELECT 1; -- one\n/* a\n note */ ; INSERT INTO kept\r\n VALUES (1), (1);",
        "3: note */ ; INSERT INTO kept",
        "UNIQUE constraint failed: kept.a",
    ),
    ("SELECT 1;\nINSERT INTO kept", "2: INSERT INTO kept", CUT),
    ("SELECT 'open", "1: SELECT 'open", CUT),
    (
        "SELECT \"open; SELECT 1;",
        "1: SELECT \"open; SELECT 1;",
        CUT,
    ),
    ("SELECT `open", "1: SELECT `open", CUT),
    ("SELECT [open", "1: SELECT [open", CUT),
    (
        "CREATE TRIGGER t AFTER INSERT ON kept BEGIN SELECT 1;",
        "1: CREATE TRIGGER t AFTER INSERT ON kept BEGIN SELECT 1;",
        CUT,
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exec_names_the_line_and_the_error_of_sqlite() {
    // A line of a dump: 1 MB, and of characters of two bytes.
    let long = format!("SELECT 1;\nSELECT no_column; -- {}", "ä".repeat(500_000));
    let shown = format!("2: SELECT no_column; -- {}...", "ä".repeat(279));
    let mut errors = ERRORS.to_vec();
    errors.push((&long, &shown, "no such column: no_column"));
    let statements: Vec<&str> = errors.iter().map(|(sql, ..)| *sql).collect();
    let worker = WORKER.replace("STATEMENTS", &json!(statements).to_string());
    let dev = Dev::start(CONFIG, &worker, &[]).await;
    let (status, body) = dev.get("/").await;
    assert_eq!(status, 200, "{body}\n{}", dev.log());
    let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(answer["errors"].as_array().unwrap().len(), errors.len());
    let wrong: Vec<String> = (errors.iter().zip(answer["errors"].as_array().unwrap()))
        .map(|((_, line, error), got)| (format!("Error in line {line}: {error}"), got))
        .filter(|(wanted, got)| *got != wanted)
        .map(|(wanted, got)| format!("wanted {wanted}\n   got {got}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // A failed call leaves nothing, and SQL that ends without a semicolon runs.
    assert_eq!((&answer["rows"], &answer["count"]), (&json!(0), &json!(2)));
}
