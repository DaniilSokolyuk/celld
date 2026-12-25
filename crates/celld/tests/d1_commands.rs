// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `celld d1 migrations` and `celld d1 execute`, against a node and its bucket. The rows
//! go to stdout and everything else to stderr.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;

const CONFIG: &str = r#"{
  "name":"commands", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const CUT: &str = "the SQL ends in an incomplete statement";

struct Project {
    root: tempfile::TempDir,
    s3: s3::S3,
    node: Option<Child>,
}

/// The exit code, stdout and stderr.
type Printed = (i32, String, String);

impl Project {
    /// A project with a table `a` of the rows 1 and 2 in its first migration, on a node.
    async fn start() -> Self {
        let mut project = Self {
            root: tempfile::tempdir().unwrap(),
            s3: s3::S3::serve().await,
            node: None,
        };
        project.write("wrangler.json", CONFIG);
        project.write(
            "index.js",
            "export default { fetch() { return new Response('ok'); } };",
        );
        std::fs::create_dir(project.root.path().join("migrations")).unwrap();
        project.write(
            "migrations/0001_a.sql",
            "CREATE TABLE a (x);\nINSERT INTO a VALUES (1), (2);",
        );
        let (code, _, stderr) = project.celld(&["deploy", "."]).await;
        assert_eq!(code, 0, "{stderr}");
        let mut node = (project.command(&["--no-control-plane"]))
            .args(["--listen", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(node.stdout.take().unwrap()).lines();
        let listens = async {
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.starts_with("celld internal listening on ") {
                    return;
                }
            }
            panic!("the node exited");
        };
        (tokio::time::timeout(Duration::from_secs(60), listens).await).expect("no node");
        project.node = Some(node);
        project
    }

    fn write(&self, file: &str, text: &str) {
        std::fs::write(self.root.path().join(file), text).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let root: &Path = self.root.path();
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command
            .current_dir(root)
            .args(args)
            .args(["--bucket", s3::BUCKET])
            .env_clear()
            .env("CELLD_WATCH", root.join("node"))
            .env("CELLD_NODE", "node")
            .env("CELLD_MAX_RSS_MB", "0")
            .env("RUST_LOG", "error")
            .envs(self.s3.env())
            .kill_on_drop(true);
        command
    }

    async fn celld(&self, args: &[&str]) -> Printed {
        let output = self.command(args).output();
        let output = (tokio::time::timeout(Duration::from_secs(60), output).await)
            .expect("the command did not end")
            .unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (
            output.status.code().unwrap(),
            text(output.stdout),
            text(output.stderr),
        )
    }

    async fn migrations(&self, action: &str) -> Printed {
        self.celld(&["d1", "migrations", action, "db"]).await
    }

    async fn execute(&self, sql: &str) -> Printed {
        self.celld(&["d1", "execute", "db", "--command", sql]).await
    }

    /// The first column of what `sql` selects.
    async fn select(&self, sql: &str) -> Vec<String> {
        let (code, stdout, stderr) = self.execute(sql).await;
        assert_eq!(code, 0, "{stderr}");
        // Without the names of the columns and the rule below them.
        stdout
            .lines()
            .skip(2)
            .map(|line| line.trim().to_owned())
            .collect()
    }
}

/// The command failed with this in its error, and gave no rows.
#[track_caller]
fn assert_failed((code, stdout, stderr): &Printed, error: &str) {
    assert_eq!((*code, stdout.as_str()), (1, ""), "{stderr}");
    assert!(stderr.contains(error), "no {error:?} in {stderr}");
}

#[track_caller]
fn assert_done((code, stdout, stderr): &Printed, rows: &str, message: &str) {
    assert_eq!((*code, stdout.as_str()), (0, rows), "{stderr}");
    assert!(stderr.contains(message), "no {message:?} in {stderr}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_migration_that_fails_leaves_nothing_and_applies_after_its_repair() {
    let project = Project::start().await;
    project.write(
        "migrations/0002_b.sql",
        "-- second\nINSERT INTO a VALUES (3);\nINSERT INTO nowhere VALUES (1)",
    );
    let both = "0001_a.sql\n0002_b.sql\n";
    assert_done(&project.migrations("list").await, both, "");

    let applied = project.migrations("apply").await;
    assert_failed(&applied, "Applied 0001_a.sql");
    assert_failed(
        &applied,
        "D1_ERROR: Error in line 3: INSERT INTO nowhere VALUES (1): no such table: nowhere",
    );
    assert!(!applied.2.contains("Applied 0002_b.sql"), "{}", applied.2);
    assert_eq!(project.select("SELECT x FROM a").await, ["1", "2"]);
    let recorded = "SELECT name FROM d1_migrations";
    assert_eq!(project.select(recorded).await, ["0001_a.sql"]);

    project.write("migrations/0002_b.sql", "INSERT INTO a VALUES ('open");
    assert_failed(&project.migrations("apply").await, CUT);
    assert_done(&project.migrations("list").await, "0002_b.sql\n", "");

    project.write("migrations/0002_b.sql", "INSERT INTO a VALUES (3)");
    assert_done(&project.migrations("apply").await, "", "Applied 0002_b.sql");
    for action in ["list", "apply"] {
        assert_done(
            &project.migrations(action).await,
            "",
            "No migrations to apply.",
        );
    }
    assert_eq!(project.select("SELECT x FROM a").await, ["1", "2", "3"]);
    assert_eq!(project.select(recorded).await, ["0001_a.sql", "0002_b.sql"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_prints_rows_and_undoes_what_fails() {
    let project = Project::start().await;
    assert_done(&project.migrations("apply").await, "", "Applied 0001_a.sql");

    let two = "SELECT x, 'ä' AS name FROM a; SELECT NULL AS seven";
    let printed = project.execute(two).await;
    let tables = "x  name\n-  ----\n1  ä\n2  ä\n\nseven\n-----\n\n";
    assert_done(&printed, tables, "Executed 2 statement(s) in ");
    let json = (project.celld(&["d1", "execute", "db", "--json", "--command", two])).await;
    assert_done(
        &json,
        "{\"name\":\"ä\",\"x\":1}\n{\"name\":\"ä\",\"x\":2}\n{\"seven\":null}\n",
        "Executed 2 statement(s) in ",
    );

    for (sql, error) in [
        (
            "SELECT * FROM missing",
            "D1_EXEC_ERROR: Error in line 1: SELECT * FROM missing: no such table: missing",
        ),
        (
            "INSERT INTO a VALUES (4);\nSELEC 1;\nSELECT 2",
            "Error in line 2: SELEC 1;: near \"SELEC\": syntax error",
        ),
        ("INSERT INTO a VALUES (4); INSERT INTO a VALUES (", CUT),
    ] {
        assert_failed(&project.execute(sql).await, error);
    }

    // A dump, whose lines are long. The error shows the first 300 characters of one.
    let long = "z".repeat(50_000);
    let dump =
        |table| format!("INSERT INTO a VALUES (5);\nINSERT INTO {table} VALUES ('{long}');\n");
    let execute = ["d1", "execute", "db", "--file", "dump.sql"];
    project.write("dump.sql", &dump("nowhere"));
    let failed = project.celld(&execute).await;
    assert_failed(&failed, "Error in line 2: INSERT INTO nowhere VALUES ('zzz");
    assert_failed(&failed, "zzz...: no such table: nowhere");
    assert!(failed.2.len() < 1_000, "{}", failed.2);

    // None of the failed calls has left a row.
    assert_eq!(project.select("SELECT x FROM a").await, ["1", "2"]);
    project.write("dump.sql", &dump("a"));
    let done = project.celld(&execute).await;
    assert_done(&done, "", "Executed 2 statement(s) in ");
    let lengths = "SELECT length(x) FROM a";
    assert_eq!(project.select(lengths).await, ["1", "1", "1", "50000"]);
}
