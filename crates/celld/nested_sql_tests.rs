// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Virtual tables that lead to the next one, more of them than the stack holds. Each
//! is legal. A thread of the node holds some thousand, which take minutes to make, so
//! the thread here is short. `tests/nested_sql.rs` has the tables that lead to
//! themselves, in a real node.

use super::*;

/// The levels of a chain. A release build needs some 1.1 KiB of stack for each.
const CHAIN: usize = 200;

/// Room for a call of this file and for some levels, beside what the guard keeps free.
const STACK: usize = celld_ltx::sql_stack::LEFT + 128 * 1024;

const ERROR: &str = "ran too many statements inside each other";

fn schema() -> String {
    let mut sql = "CREATE TABLE a0(x); INSERT INTO a0 VALUES ('two');".to_owned();
    for i in 0..=CHAIN {
        sql += &format!("CREATE VIRTUAL TABLE v{i} USING vec0(e float[2]);");
    }
    for i in 0..CHAIN {
        let next = i + 1;
        sql += &format!(
            "CREATE TRIGGER x{i} AFTER INSERT ON v{i}_rowids BEGIN \
             INSERT INTO v{next}(e) VALUES ('[1,2]'); END;"
        );
        sql += &format!("CREATE VIRTUAL TABLE a{next} USING fts5(x, content=a{i});");
    }
    sql
}

/// Runs one statement as an object does and as D1 does.
fn both(sql: &str) -> [Result<String, String>; 2] {
    let object = sql_cursor_start("chain", sql, &[]);
    let object = object.map(|(cursor, _, row, _, _)| {
        sql_cursor_close(cursor);
        format!("{row:?}")
    });
    let request = serde_json::json!({ "mode": "prepared", "sql": sql }).to_string();
    let reply = d1_run_json("chain", &request);
    let d1 = match reply.starts_with(r#"{"ok""#) {
        true => Ok(reply),
        false => Err(reply),
    };
    [object, d1]
}

fn count(sql: &str) -> i64 {
    with("chain", |c| c.query_row(sql, [], |row| row.get(0)).unwrap()).unwrap()
}

fn chains_end() {
    // The vec0 chain writes, the other one reads.
    let write = "INSERT INTO v0(e) VALUES ('[1,2]')";
    let read = format!("SELECT x FROM a{CHAIN} WHERE rowid = 1");
    let rows = || count("SELECT count(*) FROM v0_rowids") + count("SELECT count(*) FROM v0_chunks");
    for sql in [write, &read] {
        for answer in both(sql) {
            let error = answer.unwrap_err();
            assert!(error.contains(ERROR), "{sql}: {error}");
        }
        assert_eq!(rows(), 0, "{sql}");
        assert_eq!(sql_critical_error("chain"), None);
    }
    // A batch is undone whole, and the database goes on.
    let batch = serde_json::json!({ "mode": "batch", "statements": [
        { "sql": "INSERT INTO a0 VALUES ('gone')" }, { "sql": write },
    ]});
    let reply = d1_run_json("chain", &batch.to_string());
    assert!(reply.contains(ERROR), "{reply}");
    assert_eq!((count("SELECT count(*) FROM a0"), rows()), (1, 0));

    // As many as there is room for, by an object and by D1.
    both("DROP TRIGGER x5")[0].as_ref().unwrap();
    for sql in [write, "SELECT x FROM a5 WHERE rowid = 1"] {
        for answer in both(sql) {
            answer.unwrap();
        }
    }
    assert_eq!(count("SELECT count(*) FROM v5_rowids"), 2);
    let check = with("chain", |c| {
        c.query_row(
            "SELECT quick_check FROM pragma_quick_check('a0')",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
    });
    assert_eq!(check.as_deref(), Some("ok"));
}

#[test]
fn nested_chains_of_virtual_tables_end_with_an_error() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("chain");
    let path = path.to_str().unwrap().to_owned();
    // One thread makes the tables, and the short one uses them.
    let make = {
        let path = path.clone();
        move || {
            crate::asyncrt::unit_test_runtime();
            let cells = Cells::default();
            let _installed = cells.install();
            open_with_compat("chain", &path, true).unwrap();
            sql_exec("chain", &schema(), &[]).unwrap();
            close("chain");
        }
    };
    let short = move || {
        crate::asyncrt::unit_test_runtime();
        let cells = Cells::default();
        let _installed = cells.install();
        open_with_compat("chain", &path, true).unwrap();
        chains_end();
        close("chain");
    };
    std::thread::spawn(make).join().unwrap();
    let thread = std::thread::Builder::new().stack_size(STACK);
    thread.spawn(short).unwrap().join().unwrap();
}
