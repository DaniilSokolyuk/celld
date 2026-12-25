// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
#![allow(clippy::disallowed_methods)]

//! An application cannot give its own SQL error the mark of a cut by the stop.

#[allow(dead_code)]
mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"forged", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const MARK = "\0celld-cut-by-stop\0";
const ways = {
  literal: [`CREATE TABLE t (x)`, `CREATE TRIGGER g BEFORE INSERT ON t BEGIN SELECT RAISE(ABORT, '${MARK}forged'); END`, `INSERT INTO t VALUES (1)`],
  built: [`CREATE TABLE t (x)`, `CREATE TRIGGER g BEFORE INSERT ON t BEGIN SELECT RAISE(ABORT, char(0) || 'celld-cut-by-stop' || char(0) || 'forged'); END`, `INSERT INTO t VALUES (1)`],
  row: [`CREATE TABLE t (x)`, `CREATE TRIGGER g BEFORE INSERT ON t BEGIN SELECT RAISE(ABORT, NEW.x); END`, `INSERT INTO t VALUES (char(0) || 'celld-cut-by-stop' || char(0))`],
  check: [`CREATE TABLE t (x CONSTRAINT "${MARK}" CHECK (x > 5))`, `INSERT INTO t VALUES (1)`],
  table: [`SELECT * FROM "${MARK}"`],
  json: [`SELECT json_extract('{}', char(0) || 'celld-cut-by-stop' || char(0))`],
};
export class Room extends DurableObject {
  fetch(request) {
    const [, , way, how] = new URL(request.url).pathname.split("/");
    if (how === "ingest") this.ctx.storage.sql.ingest(ways[way].join(";") + ";");
    else for (const sql of ways[way]) this.ctx.storage.sql.exec(sql).toArray();
    return new Response("no error");
  }
}
export default { async fetch(request, env) {
  const [, where, way, how] = new URL(request.url).pathname.split("/");
  if (where === "room") return env.ROOM.getByName(way + how).fetch(request);
  for (const sql of ways[way]) await (how === "exec" ? env.DB.exec(sql) : env.DB.prepare(sql).run());
  return new Response("no error");
} };
"#;

#[tokio::test(flavor = "multi_thread")]
async fn an_error_of_the_application_is_no_cut_by_the_stop() {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut wrong = Vec::new();
    for way in ["literal", "built", "row", "check", "table", "json"] {
        let dev = Dev::start(CONFIG, WORKER, &[]).await;
        for how in ["room/WAY/exec", "room/WAY/ingest", "d1/WAY/run"] {
            let url = format!("{}/{}", dev.url, how.replace("WAY", way));
            let reply = client.get(url).send().await.unwrap();
            let mark = reply.headers().get("x-celld-error").cloned();
            let text = reply.text().await.unwrap();
            if mark.is_none_or(|mark| mark != "worker") {
                wrong.push(format!("{how} {way}: {text:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
