// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Statements that a virtual table runs inside a statement, until the stack ended and
//! the node with it: see `crates/ltx/sqlite/celld_sqlite_guard.h`.

mod support;

use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"nested", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "compatibility_flags":["sqlite_vec"],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// Runs statements one by one and answers with the rows of each, or with its error.
/// "deep" runs each where JavaScript has no stack left for one more call.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const values = (rows) => (rows ?? []).map((row) => Object.values(row).join("|"));

// Runs `probe` ever nearer to the end of the stack, until JavaScript has no room for it,
// and then `run` once, a little above that.
const down = (left, work) => left ? down(left - 1, work) : work();
const atTheEnd = (probe, run) => {
  const fits = (depth) => {
    try { down(depth, probe); return true; } catch (error) {
      if (!(error instanceof RangeError)) throw error;
      return false;
    }
  };
  let [fit, not] = [0, 100_000];
  while (not - fit > 1) {
    const middle = Math.floor((fit + not) / 2);
    if (fits(middle)) fit = middle; else not = middle;
  }
  if (fit < 1000) throw new Error(`only ${fit} calls`);
  // Optimized calls are smaller than others, so the same depth can be too much later.
  for (let started = false; ; ) {
    fit = Math.floor(fit * 0.95);
    try { return down(fit, () => { started = true; return run(); }); } catch (error) {
      if (started || !(error instanceof RangeError)) throw error;
    }
  }
};

export class Room extends DurableObject {
  born = crypto.randomUUID();
  one(sql) {
    const rows = [];
    try {
      for (const row of this.ctx.storage.sql.exec(sql)) rows.push(row);
      return values(rows);
    } catch (error) {
      if (error instanceof RangeError) throw error;
      return `error: ${error.message}` + (rows.length ? ` after ${rows.length}` : "");
    }
  }
  async fetch(request) {
    const { pathname, search, searchParams } = new URL(request.url);
    const statements = await request.json();
    const { storage } = this.ctx;
    if (pathname.startsWith("/transaction")) {
      // The application catches the error and goes on, in a transaction.
      const answers = [];
      const work = () => { for (const sql of statements) answers.push(this.one(sql)); };
      const start = () => searchParams.has("async")
        ? storage.transaction(async () => { await null; down(depth, work); })
        : down(depth, () => storage.transactionSync(work));
      const depth = Number(searchParams.get("depth") ?? 0);
      try { await start(); }
      catch (error) { answers.push(`transaction: ${error.message}`); }
      return Response.json({ answers, born: this.born });
    }
    if (search) {
      const open = storage.sql.exec("SELECT value FROM kept ORDER BY value");
      const first = open.next().value.value;
      const answers = statements.map((sql) => this.one(sql));
      const rest = [...open].map((row) => row.value);
      return Response.json({ answers, first, rest });
    }
    const run = (sql) => pathname.startsWith("/deep") ? atTheEnd(() => this.one("SELECT 1"), () => this.one(sql)) : this.one(sql);
    return Response.json({ answers: statements.map(run), born: this.born });
  }
}
export default {
  async fetch(request, { DB, ROOM }) {
    const { pathname } = new URL(request.url);
    if (request.method !== "POST") return new Response("ok");
    if (!pathname.startsWith("/d1")) {
      try { return await ROOM.getByName(pathname).fetch(request); }
      catch (error) { return Response.json({ answers: [], failed: error.message }); }
    }
    const answers = [];
    for (const sql of await request.json()) {
      try { answers.push(values((await DB.prepare(sql).all()).results)); }
      catch (error) { answers.push(`error: ${error.message}`); }
    }
    return Response.json({ answers });
  },
};
"#;

/// The reply to statements that all ran.
async fn run(dev: &Dev, path: &str, statements: &[String]) -> Value {
    let reply = ask(dev, path, statements).await;
    let answers = reply["answers"].as_array().unwrap().len();
    assert_eq!(answers, statements.len(), "{path}: {reply}");
    reply
}

/// No reply is a node that has ended.
async fn ask(dev: &Dev, path: &str, statements: &[String]) -> Value {
    let url = format!("{}/{path}", dev.url);
    let request = reqwest::Client::new().post(url).json(statements).send();
    let reply = request.await.unwrap_or_else(|error| {
        panic!("{path}: the node is gone: {error}\n{}", dev.log());
    });
    reply.json().await.unwrap()
}

fn texts(statements: &[&str]) -> Vec<String> {
    statements.iter().map(|sql| (*sql).to_owned()).collect()
}

const TOO_DEEP: &str = "ran too many statements inside each other";

struct Case {
    name: &'static str,
    schema: Vec<String>,
    /// Ended the node.
    falls: String,
    /// What the tables of the case hold before and after.
    look: String,
    /// Takes the circle away, so that `then` works.
    mend: String,
    then: String,
}

fn cases() -> Vec<Case> {
    let vec0 = "CREATE VIRTUAL TABLE v USING vec0(e float[2])";
    let rows = "INSERT INTO v(rowid, e) VALUES (1, '[1,2]'), (2, '[3,4]')";
    let insert = "INSERT INTO v(e) VALUES ('[5,6]')";
    let look =
        "SELECT (SELECT group_concat(rowid) FROM v_rowids), (SELECT hex(validity) FROM v_chunks)";
    let case = |name, schema: &[&str], falls: &str, look: &str, mend: &str, then: &str| Case {
        name,
        schema: texts(schema),
        falls: falls.to_owned(),
        look: look.to_owned(),
        mend: mend.to_owned(),
        then: then.to_owned(),
    };
    vec![
        case(
            "insert",
            &[vec0, rows, "CREATE TRIGGER x AFTER INSERT ON v_rowids BEGIN INSERT INTO v(e) VALUES ('[1,2]'); END"],
            insert,
            look,
            "DROP TRIGGER x",
            insert,
        ),
        case(
            "delete",
            &[vec0, rows, "CREATE TRIGGER x BEFORE DELETE ON v_rowids BEGIN DELETE FROM v WHERE rowid = 1; END"],
            "DELETE FROM v WHERE rowid = 1",
            look,
            "DROP TRIGGER x",
            "DELETE FROM v WHERE rowid = 2",
        ),
        case(
            "auxiliary",
            &[
                "CREATE VIRTUAL TABLE v USING vec0(p text partition key, e float[2], +x text)",
                "INSERT INTO v(p, e, x) VALUES ('a', '[1,2]', 't')",
                "CREATE TRIGGER x AFTER INSERT ON v_auxiliary BEGIN INSERT INTO v(p, e) VALUES ('q', '[1,2]'); END",
            ],
            "INSERT INTO v(p, e) VALUES ('q', '[1,2]')",
            // An ordinary error of the inner statement leaves a row in one of the two.
            "SELECT (SELECT count(*) FROM v_rowids), (SELECT count(*) FROM v_auxiliary), (SELECT count(*) FROM v_chunks)",
            "DROP TRIGGER x",
            "INSERT INTO v(p, e) VALUES ('q', '[1,2]')",
        ),
        case(
            "view",
            &[
                vec0,
                rows,
                "DROP TABLE v_rowids",
                "CREATE VIEW v_rowids AS SELECT rowid, rowid AS id, 1 AS chunk_id, 0 AS chunk_offset FROM v",
            ],
            "SELECT rowid FROM v",
            "SELECT count(*) FROM v_chunks",
            "DROP VIEW v_rowids",
            "SELECT count(*) FROM v_chunks",
        ),
    ]
}

/// Runs a case at `path`, and returns what the statement that fell answers.
async fn play(dev: &Dev, path: &str, case: &Case) -> String {
    let name = case.name;
    let made = run(dev, path, &case.schema).await;
    let made = made["answers"].as_array().unwrap();
    assert!(
        made.iter().all(|answer| answer == &json!([])),
        "{path}: {made:?}"
    );
    let steps = [&case.look, &case.falls, &case.look, &case.mend, &case.then];
    let mut answers = Vec::new();
    for step in steps {
        let reply = run(dev, path, std::slice::from_ref(step)).await;
        answers.push(reply["answers"][0].clone());
    }
    let error = answers[1]
        .as_str()
        .unwrap_or_else(|| panic!("{path} {name}: {answers:?}"));
    assert!(error.contains(TOO_DEEP), "{path} {name}: {error}");
    assert_eq!(answers[2], answers[0], "{path} {name}: not all is undone");
    for answer in &answers[3..] {
        assert!(answer.is_array(), "{path} {name}: {answers:?}");
    }
    let check = run(dev, path, &texts(&["PRAGMA quick_check"])).await;
    assert_eq!(check["answers"], json!([["ok"]]), "{path} {name}");
    error.to_owned()
}

/// The object is also asked where its JavaScript is at the end of its stack.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_statements_end_with_an_error_and_leave_nothing() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    for case in cases() {
        // One D1 database for all: the tables of the last case go first.
        let clean = ["DROP TRIGGER IF EXISTS x", "DROP TABLE IF EXISTS v"];
        for place in ["object", "deep"] {
            play(&dev, &format!("{place}-{}", case.name), &case).await;
        }
        let error = play(&dev, "d1", &case).await;
        assert!(error.contains("D1_ERROR"), "{error}");
        if case.name == "view" {
            break;
        }
        let cleaned = run(&dev, "d1", &texts(&clean)).await;
        assert_eq!(cleaned["answers"], json!([[], []]), "{}", case.name);
    }
}

/// Runs `falls` between two writes of a transaction whose application catches the error, at
/// twenty depths of the call, and says where something of the transaction is left or the
/// object went on. The depth decides which statement of the circle finds the stack short,
/// one that writes or one that reads.
async fn transactions(dev: &Dev, name: &str, case: &Case, falls: &str) -> Vec<String> {
    let mut wrong = Vec::new();
    for step in 0..20 {
        let path = format!("transaction-{name}-{}-{step}", case.name);
        let mut schema = texts(&["CREATE TABLE kept (value)"]);
        schema.extend(case.schema.clone());
        let made = run(dev, &path, &schema).await;
        let before = run(dev, &path, std::slice::from_ref(&case.look)).await;
        let way = if step % 2 == 0 { "" } else { "&async" };
        let failed = ask(
            dev,
            &format!("{path}?depth={}{way}", step * 13),
            &[
                "INSERT INTO kept VALUES (1)".to_owned(),
                falls.to_owned(),
                "INSERT INTO kept VALUES (2)".to_owned(),
            ],
        )
        .await;
        assert!(failed.to_string().contains(TOO_DEEP), "{path}: {failed}");
        let after = run(
            dev,
            &path,
            &[case.look.clone(), "SELECT count(*) FROM kept".to_owned()],
        )
        .await;
        if after["answers"] != json!([before["answers"][0], ["0"]]) {
            wrong.push(format!("{path}: {} is left", after["answers"]));
        }
        if after["born"] == made["born"] {
            wrong.push(format!("{path}: the object went on"));
        }
    }
    wrong
}

/// In a transaction of the application the whole of it is undone and the object starts
/// again, as after a statement that ran out of time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_statements_in_a_transaction_reset_the_object() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let mut wrong = Vec::new();
    for case in cases() {
        wrong.extend(transactions(&dev, "one", &case, &case.falls).await);
    }
    assert!(wrong.is_empty(), "{} of 160: {wrong:#?}", wrong.len());
}

/// A cursor that has given a row is cut at a later one, and one call has statements before
/// and after the one that is cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_after_a_row_or_between_statements_leaves_nothing() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let mut wrong = Vec::new();
    let view = cases().pop().unwrap();
    let later = "SELECT 0 UNION ALL SELECT rowid FROM v";
    // Outside of a transaction, to see that the row is out before the error.
    let made = run(&dev, "object-later", &view.schema).await;
    let reply = run(&dev, "object-later", &texts(&[later])).await;
    let error = reply["answers"][0].as_str().unwrap();
    assert!(
        error.contains(TOO_DEEP) && error.ends_with("after 1"),
        "{reply}"
    );
    assert_eq!(reply["born"], made["born"]);
    wrong.extend(transactions(&dev, "later", &view, later).await);

    for case in cases() {
        let falls = &case.falls;
        let many = format!("INSERT INTO kept VALUES (3); {falls}; INSERT INTO kept VALUES (4)");
        wrong.extend(transactions(&dev, "many", &case, &many).await);
    }
    assert!(wrong.is_empty(), "{} of 200: {wrong:#?}", wrong.len());
}

/// SQLite keeps an interrupt for as long as any cursor is open. The guard takes it
/// back, so what else runs on the connection goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_statements_that_fail_leave_an_open_cursor_alone() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let case = cases().pop().unwrap();
    let mut schema = texts(&[
        "CREATE TABLE kept (value)",
        "INSERT INTO kept VALUES (1), (2), (3)",
    ]);
    schema.extend(case.schema);
    let made = run(&dev, "object-cursor", &schema).await;
    assert!(!made.to_string().contains("error"), "{made}");
    let statements = [case.falls, "SELECT count(*) FROM kept".to_owned()];
    let reply = run(&dev, "object-cursor?beside=cursor", &statements).await;
    let error = reply["answers"][0].as_str().unwrap();
    assert!(error.contains(TOO_DEEP), "{reply}");
    assert_eq!(reply["answers"][1], json!(["3"]));
    assert_eq!(
        (&reply["first"], &reply["rest"]),
        (&json!(1), &json!([2, 3]))
    );
}

/// The deepest that each limit of a cell allows still runs, also at the end of the
/// stack of JavaScript.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_sql_within_the_limits_still_runs() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let nest = |inner: &str, open: &str, close: &str, times: usize| {
        format!("{}{inner}{}", open.repeat(times), close.repeat(times))
    };
    let mut steps: Vec<(String, Value)> = Vec::new();
    let mut rows = |sql: String, answer: Value| steps.push((sql, answer));
    rows(format!("SELECT 1{}", " + 1".repeat(98)), json!(["99"]));
    rows(
        nest("SELECT 1 AS a", "SELECT a FROM (", ")", 45),
        json!(["1"]),
    );
    rows("CREATE VIEW w0 AS SELECT 1 AS a".to_owned(), json!([]));
    for i in 1..=50 {
        let view = format!("CREATE VIEW w{i} AS SELECT (SELECT a FROM w{}) AS a", i - 1);
        rows(view, json!([]));
    }
    rows("SELECT a FROM w50".to_owned(), json!(["1"]));
    for i in 0..=9 {
        rows(format!("CREATE TABLE t{i} (a)"), json!([]));
    }
    for i in 0..9 {
        let next = i + 1;
        rows(
            format!("CREATE TRIGGER x{i} AFTER INSERT ON t{i} BEGIN INSERT INTO t{next} VALUES (new.a); END"),
            json!([]),
        );
    }
    rows("INSERT INTO t0 VALUES (7)".to_owned(), json!([]));
    rows("SELECT a FROM t9".to_owned(), json!(["7"]));
    let json_text =
        "replace(printf('%900s', ''), ' ', '[') || '1' || replace(printf('%900s', ''), ' ', ']')";
    rows(
        format!("SELECT count(*) FROM json_tree({json_text})"),
        json!(["901"]),
    );
    rows(format!("SELECT length(json({json_text}))"), json!(["1801"]));
    rows(
        format!("SELECT printf('%2000s', '') LIKE '{}%'", "%a".repeat(24)),
        json!(["0"]),
    );
    let columns: Vec<_> = (1..99)
        .map(|i| format!("c{i} AS (c{} + 1)", i - 1))
        .collect();
    rows(
        format!("CREATE TABLE g (c0, {})", columns.join(", ")),
        json!([]),
    );
    rows("INSERT INTO g VALUES (1)".to_owned(), json!([]));
    rows("SELECT c98 FROM g".to_owned(), json!(["99"]));
    // Virtual tables that lead to each other, and end.
    rows("CREATE TABLE a0 (x)".to_owned(), json!([]));
    rows("INSERT INTO a0 VALUES ('two')".to_owned(), json!([]));
    for i in 1..=20 {
        let content = i - 1;
        rows(
            format!("CREATE VIRTUAL TABLE a{i} USING fts5(x, content=a{content})"),
            json!([]),
        );
    }
    rows(
        "SELECT x FROM a20 WHERE rowid = 1".to_owned(),
        json!(["two"]),
    );
    for i in 0..=8 {
        rows(
            format!("CREATE VIRTUAL TABLE v{i} USING vec0(e float[2])"),
            json!([]),
        );
    }
    for i in 0..8 {
        let next = i + 1;
        rows(
            format!("CREATE TRIGGER y{i} AFTER INSERT ON v{i}_rowids BEGIN INSERT INTO v{next}(e) VALUES ('[1,2]'); END"),
            json!([]),
        );
    }
    rows("INSERT INTO v0(e) VALUES ('[1,2]')".to_owned(), json!([]));
    rows("SELECT count(*) FROM v8_rowids".to_owned(), json!(["1"]));
    let (sql, expected): (Vec<_>, Vec<_>) = steps.into_iter().unzip();
    for place in ["d1", "object", "deep"] {
        let answers = run(&dev, place, &sql).await["answers"].take();
        for ((sql, expected), answer) in sql.iter().zip(&expected).zip(answers.as_array().unwrap())
        {
            assert_eq!(answer, expected, "{place}: {sql}");
        }
        assert_eq!(answers.as_array().unwrap().len(), sql.len(), "{place}");
    }
}
