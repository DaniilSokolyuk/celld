// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The answer of a D1 batch: what it says, what it weighs, and where it ends.

mod support;

use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"batch", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"},
                  {"binding":"OTHER","database_name":"other","database_id":"other"}]
}"#;

const WORKER: &str = r#"
const failure = async (work) => {
  try { await work(); } catch (error) { return [error.message, error.cause.message]; }
  return "no error";
};
const without = (results) =>
  JSON.stringify(results, (key, value) => key === "duration" ? typeof value : value);
const p = (sql, ...values) => (DB) => DB.prepare(sql).bind(...values);
const routes = {
  // Two databases that begin alike.
  async same(DB, OTHER) {
    await OTHER.exec("CREATE TABLE kept (value)");
    const statements = [
      p("CREATE TABLE s (id INTEGER PRIMARY KEY, value)"),
      p("INSERT INTO s (value) VALUES (?), (?) RETURNING *", new Uint8Array([0, 255]), "\"\\\n\u0001é𝄞"),
      p("INSERT INTO s (value) VALUES (?)", null),
      p("SELECT *, 0.1 + id, 9223372036854775807 AS large, 1.0 AS one FROM s"),
      p("SELECT 1 AS \"__proto__\", x'' AS empty, 1e400 AS infinite"),
      p("SELECT * FROM s WHERE 0"),
      p("UPDATE s SET value = 1"),
    ];
    const one = [];
    for (const statement of statements) one.push(await statement(OTHER).all());
    const batch = await DB.batch(statements.map((statement) => statement(DB)));
    return { one: without(one), batch: without(batch), keys: Object.keys(batch[0].meta) };
  },
  small: async (DB) => (await DB.batch([DB.prepare("SELECT 1")])).length,
  async large(DB) {
    const insert = DB.prepare("INSERT INTO kept VALUES (?)");
    const results = await DB.batch(Array.from({ length: 100_000 }, (_, i) => insert.bind(i)));
    return [results.length, results[99_999].meta.last_row_id];
  },
  // Each nearly 32 MiB as the rows are counted: a control character has six bytes in JSON,
  // and a byte of a BLOB is a number for the application.
  async rows(DB) {
    const text = "SELECT replace(hex(zeroblob(250000)), '0', char(1)) AS value";
    const [texts, blobs] = await Promise.all([
      DB.batch(Array(11).fill(DB.prepare(text))),
      DB.batch(Array(2).fill(DB.prepare("SELECT zeroblob(2090000) AS value"))),
    ]);
    const size = (results) =>
      results.reduce((sum, { results: [{ value }] }) => sum + value.length, 0);
    return [size(texts), size(blobs), texts[10].results[0].value === "\u0001".repeat(500_000)];
  },
  // A result without a row has 90 KB of column names.
  async limit(DB) {
    const names = Array.from({ length: 100 }, (_, i) => `1 AS "${String(i).padStart(900, "c")}"`);
    await DB.exec(`CREATE VIEW wide AS SELECT ${names.join(", ")}`);
    const wide = DB.prepare("SELECT * FROM wide WHERE 0");
    const insert = DB.prepare("INSERT INTO kept VALUES (1)");
    const batch = (count) => DB.batch([insert, ...Array(count).fill(wide)]);
    const kept = () => DB.prepare("SELECT count(*) AS n FROM kept").first("n");
    const above = await failure(() => batch(745));
    const undone = await kept();
    const below = (await batch(735)).length;
    return { above, undone, below, kept: await kept() };
  },
  // The form with an array, as code in applications that are built already has it.
  async array(DB) {
    const call = (...prepared) =>
      DB._stub.__d1Batch(prepared.map(({ _sql, _params }) => ({ sql: _sql, params: _params })));
    const insert = DB.prepare("INSERT INTO kept VALUES (?)");
    const blob = new Uint8Array([0, 128, 255]);
    const [twice, empty] = await call(
      DB.prepare("SELECT 1 AS a, 2 AS a"),
      DB.prepare("SELECT 1 AS a, 2 AS b WHERE 0"),
    );
    const [first, , , , all] = await call(
      insert.bind(null),
      insert.bind(1.5),
      insert.bind("\"é"),
      insert.bind(blob.buffer),
      DB.prepare("SELECT value, typeof(value) FROM kept ORDER BY rowid"),
    );
    const rows = all.rows.map(([value, type]) =>
      [value instanceof Uint8Array ? [...value] : value, type]);
    const refused = await failure(() => call(insert.bind(7), DB.prepare("SELECT * FROM none")));
    const count = await DB.prepare("SELECT count(*) AS n FROM kept").first("n");
    const { duration, size_after, ...meta } = first.meta;
    return {
      twice: [twice.columns, twice.rows], empty: [empty.columns, empty.rows],
      keys: Object.keys(twice), rows, meta, times: [typeof duration, size_after > 0],
      refused, count,
    };
  },
  // As `limit`, on the other form.
  async arrayLimit(DB) {
    const insert = { sql: "INSERT INTO kept VALUES (1)", params: [] };
    const names = Array.from({ length: 100 }, (_, i) => `1 AS "${String(i).padStart(900, "c")}"`);
    await DB.exec(`CREATE VIEW wide AS SELECT ${names.join(", ")}`);
    const wide = { sql: "SELECT * FROM wide WHERE 0", params: [] };
    const batch = (count) => DB._stub.__d1Batch([insert, ...Array(count).fill(wide)]);
    const above = await failure(() => batch(745));
    const undone = await DB.prepare("SELECT count(*) AS n FROM kept").first("n");
    return { above, undone, below: (await batch(735)).length };
  },
};
export default {
  async fetch(request, { DB, OTHER }) {
    await DB.exec("CREATE TABLE IF NOT EXISTS kept (value)");
    return Response.json(await routes[new URL(request.url).pathname.slice(1)](DB, OTHER));
  },
};
"#;

async fn answer(dev: &Dev, path: &str) -> Value {
    let (status, body) = dev.get(path).await;
    assert_eq!(status, 200, "{body}\n{}", dev.log());
    serde_json::from_str(&body).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_answers_as_its_statements_do() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let same = answer(&dev, "/same").await;
    assert_eq!(same["batch"], same["one"]);
    let mut keys = same["keys"].as_array().unwrap().clone();
    keys.sort_by_key(|key| key.to_string());
    assert_eq!(same["keys"], json!(keys), "the order of meta");
    assert_eq!(keys.len(), 10);
}

/// The MiB that a batch of 100,000 may add to the node. With the statements and results as
/// objects on each step of the way it was about 300, and now it is about 165.
const ADDED_MIB: usize = 235;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_large_batch_is_not_held_many_times() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    answer(&dev, "/small").await;
    let before = dev.memory();
    let ended = AtomicBool::new(false);
    let (peak, large) = std::thread::scope(|scope| {
        let peak = scope.spawn(|| {
            let mut peak = 0;
            while !ended.load(Ordering::SeqCst) {
                peak = peak.max(dev.memory());
            }
            peak
        });
        let large = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(dev.get("/large"))
        });
        ended.store(true, Ordering::SeqCst);
        (peak.join().unwrap(), large)
    });
    assert_eq!(large, (200, "[100000,100000]".into()), "{}", dev.log());
    assert!(peak < before + ADDED_MIB, "{before} MiB grew to {peak}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_nearly_the_limit_pass() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(
        answer(&dev, "/rows").await,
        json!([5_500_000, 4_180_000, true])
    );
}

const TOO_LARGE: &str =
    "query result exceeds 67108864 bytes, which is more than one D1 result set can carry \
     across a binding; narrow the query, or iterate inside a Durable Object where the cursor \
     streams";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_above_the_limit_is_undone() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let limit = answer(&dev, "/limit").await;
    let error = TOO_LARGE;
    assert_eq!(
        limit,
        json!({
            "above": [format!("D1_ERROR: {error}"), error],
            "undone": 0,
            "below": 736,
            "kept": 1,
        })
    );
}

/// The answers of 0.6.3-zed.7.ds.5, the last release that had this form alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_an_array_answers_with_objects() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let array = answer(&dev, "/array").await;
    assert_eq!(array["twice"], json!([["a", "a"], [[1, 2]]]));
    assert_eq!(array["empty"], json!([["a", "b"], []]));
    assert_eq!(array["keys"], json!(["columns", "meta", "rows"]));
    let rows = json!([
        [null, "null"],
        [1.5, "real"],
        ["\"é", "text"],
        [[0, 128, 255], "blob"]
    ]);
    assert_eq!(array["rows"], rows);
    let meta = json!({
        "changed_db": true, "changes": 1, "last_row_id": 1, "rows_read": 1, "rows_written": 1,
        "served_by": "celld", "served_by_primary": true, "served_by_region": "local",
    });
    assert_eq!(array["meta"], meta);
    assert_eq!(array["times"], json!(["number", true]));
    // The error of the second write undoes the first one.
    let error = "no such table: none: SQLITE_ERROR";
    assert_eq!(
        array["refused"],
        json!([format!("D1_ERROR: {error}"), error])
    );
    assert_eq!(array["count"], 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_an_array_has_the_same_limit() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let above = [format!("D1_ERROR: {TOO_LARGE}"), TOO_LARGE.to_owned()];
    assert_eq!(
        answer(&dev, "/arrayLimit").await,
        json!({"above": above, "undone": 0, "below": 736})
    );
}
