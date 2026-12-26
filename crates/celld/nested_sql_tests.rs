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

/// The lowest address of the stack of this thread, asked as `celld_ltx::sql_stack` asks.
fn lowest_address() -> usize {
    // SAFETY: these only read the description of the calling thread. The attributes are
    // read after they have been filled in, and freed.
    #[cfg(target_os = "linux")]
    unsafe {
        let mut attributes = std::mem::MaybeUninit::uninit();
        let mut lowest = std::ptr::null_mut();
        let mut size = 0;
        let thread = libc::pthread_self();
        assert_eq!(libc::pthread_getattr_np(thread, attributes.as_mut_ptr()), 0);
        let read = libc::pthread_attr_getstack(attributes.as_ptr(), &mut lowest, &mut size);
        libc::pthread_attr_destroy(attributes.as_mut_ptr());
        assert_eq!(read, 0);
        lowest.addr()
    }
    // SAFETY: as above.
    #[cfg(target_os = "macos")]
    unsafe {
        let thread = libc::pthread_self();
        libc::pthread_get_stackaddr_np(thread).addr() - libc::pthread_get_stacksize_np(thread)
    }
}

/// Runs `work` with [`STACK`] left. A thread can have more than it was made with: glibc
/// gives it the stack of one that has ended, up to four times as large.
fn with_short_stack(lowest: usize, work: fn()) {
    let used = std::hint::black_box([0_u8; 4096]);
    if used.as_ptr().addr() - lowest > STACK {
        with_short_stack(lowest, work);
    } else {
        work();
    }
    // The call above is not the last thing here, so its frame is a new one.
    std::hint::black_box(&used);
}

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
    sql += "CREATE VIRTUAL TABLE loop USING vec0(e float[2]);\
            INSERT INTO loop(rowid, e) VALUES (1, '[1,2]'), (2, '[3,4]');\
            CREATE TRIGGER again BEFORE DELETE ON loop_rowids BEGIN \
            DELETE FROM loop WHERE rowid = 1; END;";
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
    let reply = d1_run_json("chain", &request, &mut []);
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
    let reply = d1_run_json("chain", &batch.to_string(), &mut []);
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

/// Runs `work` a little deeper in the stack each time. Which statement of a chain finds
/// the stack short depends on that: one that writes, or one that reads.
fn at_each_depth(steps: usize, work: &mut dyn FnMut()) {
    let used = std::hint::black_box([0_u8; 48]);
    work();
    if steps > 0 {
        at_each_depth(steps - 1, work);
    }
    std::hint::black_box(&used);
}

/// The application catches the error in its transaction and goes on. Nothing of the
/// transaction is left, and what comes after it finds no transaction.
fn transactions_end() {
    let write = "INSERT INTO v0(e) VALUES ('[1,2]')";
    let read = format!("SELECT x FROM a{CHAIN} WHERE rowid = 1");
    let delete = "DELETE FROM loop WHERE rowid = 1";
    let rows = || {
        ["a0", "v0_rowids", "v0_chunks", "loop_rowids"]
            .map(|table| count(&format!("SELECT count(*) FROM {table}")))
    };
    let before = rows();
    let mut kept = Vec::new();
    let mut depth = 0;
    at_each_depth(40, &mut || {
        for sql in [write, &read, delete] {
            for savepoint in [false, true] {
                let begin = match savepoint {
                    false => "BEGIN; INSERT INTO a0 VALUES ('gone')",
                    true => "BEGIN; INSERT INTO a0 VALUES ('gone'); SAVEPOINT inner",
                };
                with_mut("chain", |c| {
                    // The application begins a transaction through celld, and not in SQL.
                    let celld = |c: &mut Connection, sql| {
                        without_sql_authorizer(c, |c| c.execute_batch(sql).unwrap());
                    };
                    celld(c, begin);
                    let error = c.query_row(sql, [], |_| Ok(())).unwrap_err();
                    assert!(error.to_string().contains(ERROR), "{depth} {sql}: {error}");
                    if !c.is_autocommit() {
                        kept.push(format!("{depth} {sql}"));
                        celld(c, "ROLLBACK");
                    }
                })
                .unwrap();
                assert_eq!(rows(), before, "{depth} {sql}");
            }
            // Alone, in a statement that would commit by itself.
            assert!(
                both(sql).iter().all(|answer| answer.is_err()),
                "{depth} {sql}"
            );
            assert_eq!(rows(), before, "{depth} {sql}");
        }
        // The connection takes writes again, and commits them.
        with_mut("chain", |c| {
            c.execute_batch("CREATE TABLE IF NOT EXISTS other (x); INSERT INTO other VALUES (1)")
        })
        .unwrap()
        .unwrap();
        depth += 1;
    });
    assert_eq!(count("SELECT count(*) FROM other"), depth);
    assert_eq!(kept, Vec::<String>::new(), "the transaction is still open");
    // Not all of it at once: that is out of memory with so many virtual tables.
    for table in ["a0", "v0_rowids", "v0_chunks", "loop_rowids", "loop_chunks"] {
        let check = with("chain", |c| {
            let sql = format!("SELECT quick_check FROM pragma_quick_check('{table}')");
            c.query_row(&sql, [], |row| row.get::<_, String>(0))
        });
        assert_eq!(check.unwrap().unwrap(), "ok", "{table}");
    }
}

#[test]
fn a_statement_that_is_too_deep_leaves_nothing_of_its_transaction() {
    with_the_chain(transactions_end);
}

#[test]
fn nested_chains_of_virtual_tables_end_with_an_error() {
    with_the_chain(chains_end);
}

fn with_the_chain(work: fn()) {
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
        with_short_stack(lowest_address(), work);
        close("chain");
    };
    std::thread::spawn(make).join().unwrap();
    let thread = std::thread::Builder::new().stack_size(STACK);
    thread.spawn(short).unwrap().join().unwrap();
}
