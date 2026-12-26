// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A PRAGMA of D1 ends with its request, and one of a Durable Object stays.

mod support;

use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"pragmas", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"OBJECT","class_name":"Thing"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Thing"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Thing extends DurableObject {
  run(sql) { return this.ctx.storage.sql.exec(sql).toArray(); }
}

const SETTINGS = ["foreign_keys", "defer_foreign_keys", "ignore_check_constraints",
  "legacy_alter_table", "recursive_triggers", "reverse_unordered_selects"];

export default {
  async fetch(request, { DB, OBJECT }) {
    const refused = (work) => work.then(() => null, (error) => error.message);
    const read = async () => {
      const values = {};
      for (const name of SETTINGS) values[name] = (await DB.prepare(`PRAGMA ${name}`).first())[name];
      values.case_sensitive_like = await DB.prepare("SELECT 'a' NOT LIKE 'A' AS v").first("v");
      return values;
    };
    await DB.exec(`CREATE TABLE parent (id INTEGER PRIMARY KEY);
      CREATE TABLE child (parent REFERENCES parent (id));
      CREATE TABLE positive (n INTEGER CHECK (n > 0));`);
    const before = await read();

    // Each way to the connection, also those that fail, with each setting turned over.
    const ways = {
      run: (sql) => DB.prepare(sql).run(),
      all: (sql) => DB.prepare(sql).all(),
      raw: (sql) => DB.prepare(sql).raw(),
      first: (sql) => DB.prepare(sql).first(),
      session: (sql) => DB.withSession().prepare(sql).run(),
      sessionBatch: (sql) => DB.withSession().batch([DB.prepare(sql)]),
      batch: (sql) => DB.batch([DB.prepare(sql), DB.prepare("SELECT 1")]),
      exec: (sql) => DB.exec(sql),
      explain: (sql) => DB.prepare("EXPLAIN " + sql).run(),
      failedBatch: (sql) => DB.batch([DB.prepare(sql), DB.prepare("INSERT INTO positive VALUES ('x', 1)")]),
      failedExec: (sql) => DB.exec(sql + "; INSERT INTO missing VALUES (1)"),
      twoStatements: (sql) => DB.prepare(sql + "; SELECT 1").run(),
      oneBindTooMany: (sql) => DB.prepare(sql).bind(1).run(),
    };
    const failed = [];
    const left = [];
    for (const [way, run] of Object.entries(ways)) {
      let fails = 0;
      for (const [name, value] of Object.entries(before)) {
        if (await refused(run(`PRAGMA ${name} = ${value ? "OFF" : "ON"}`))) fails++;
        const after = await read();
        for (const other of Object.keys(before)) {
          if (after[other] !== before[other]) {
            left.push(`${way}: ${other}`);
            await DB.prepare(`PRAGMA ${other} = ${before[other] ? "ON" : "OFF"}`).run();
          }
        }
      }
      if (fails) failed.push([way, fails]);
    }

    // What a visitor sees after the request of another one.
    const child = "INSERT INTO child VALUES (1)";
    const negative = "INSERT INTO positive VALUES (-1)";
    await DB.prepare("PRAGMA foreign_keys = OFF").run();
    const childAfter = await refused(DB.prepare(child).run());
    await DB.prepare("PRAGMA ignore_check_constraints = ON").run();
    const negativeAfter = await refused(DB.prepare(negative).run());
    await DB.prepare("PRAGMA defer_foreign_keys = ON").run();
    const childFirst = await refused(DB.batch([
      DB.prepare("INSERT INTO child VALUES (2)"), DB.prepare("INSERT INTO parent VALUES (2)")]));

    // Within a batch or an exec it applies to all that follows, but for foreign_keys.
    const batch = (...sql) => DB.batch(sql.map((sql) => DB.prepare(sql)));
    const childInside = await refused(batch("PRAGMA foreign_keys = OFF", child));
    const inside = await batch("PRAGMA ignore_check_constraints = ON", negative,
      "PRAGMA case_sensitive_like = ON", "SELECT 'a' LIKE 'A' AS v",
      "PRAGMA defer_foreign_keys = ON", child, "INSERT INTO parent VALUES (1)");
    await DB.exec(`PRAGMA ignore_check_constraints = ON;\n${negative};`);
    const negatives = await DB.prepare("SELECT count(*) AS n FROM positive").first("n");

    // The connection of an object is its own.
    const object = OBJECT.get(OBJECT.idFromName("a"));
    await object.run("CREATE TABLE positive (n INTEGER CHECK (n > 0))");
    await object.run("PRAGMA ignore_check_constraints = ON");
    const objectAfter = await refused(object.run(negative));
    return Response.json({ before, failed, left, childAfter, negativeAfter, childFirst, childInside,
      like: inside[3].results[0].v, negatives, objectAfter });
  },
};
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pragma_of_d1_ends_with_its_request() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let (status, body) = dev.get("/").await;
    assert_eq!(status, 200, "{body}\n{}", dev.log());
    let seen: Value = serde_json::from_str(&body).unwrap();
    let foreign_key = "D1_ERROR: FOREIGN KEY constraint failed";
    let wanted = json!({
        "before": {
            "foreign_keys": 1, "defer_foreign_keys": 0, "ignore_check_constraints": 0,
            "legacy_alter_table": 0, "recursive_triggers": 0, "reverse_unordered_selects": 0,
            "case_sensitive_like": 0,
        },
        "failed": [["failedBatch", 7], ["failedExec", 7], ["twoStatements", 7], ["oneBindTooMany", 7]],
        "left": [],
        "childAfter": foreign_key,
        "negativeAfter": "D1_ERROR: CHECK constraint failed: n > 0",
        "childFirst": foreign_key,
        "childInside": foreign_key,
        "like": 0,
        "negatives": 2,
        "objectAfter": null,
    });
    let seen = serde_json::to_string_pretty(&seen).unwrap();
    assert_eq!(seen, serde_json::to_string_pretty(&wanted).unwrap());
}
