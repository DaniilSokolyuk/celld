// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An object that fills the V8 heap of its isolate takes down neither the
//! objects beside it nor the Worker, and nobody for longer than a moment. In an
//! isolate over its limit every call that reads rows with `toArray` throws.

// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::{Duration, Instant};

use serde_json::Value;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"heap", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

// Evaluated once in each isolate, so it names the one an object runs in.
let isolate;

export class Room extends DurableObject {
  held = [];
  async answer(mb) {
    isolate ??= crypto.randomUUID();
    for (let i = 0; i < mb; i++) this.held.push(new Array(128 * 1024).fill(i + 0.5));
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS hits (n INTEGER)");
    sql.exec("INSERT INTO hits VALUES (1)");
    const [{ hits }] = sql.exec("SELECT count(*) AS hits FROM hits").toArray();
    return { isolate, hits, held: this.held.length };
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const name = url.pathname.slice(1);
    if (name === "worker") return new Response("ok");
    try {
      const mb = Number(url.searchParams.get("mb"));
      return Response.json(await env.ROOM.getByName(name).answer(mb));
    } catch (error) {
      return new Response(`${error}`, { status: 500 });
    }
  },
};
"#;

/// The answer of an object, or the status and the text of its failure.
async fn ask(dev: &Dev, path: &str) -> Result<Value, (u16, String)> {
    let (status, body) = dev.get(path).await;
    match status {
        200 => Ok(serde_json::from_str(&body).unwrap()),
        _ => Err((status, body)),
    }
}

async fn start() -> Dev {
    Dev::start(CONFIG, WORKER, &[("CELLD_V8_HEAP_LIMIT_MB", "64")]).await
}

#[tokio::test]
async fn the_objects_of_a_full_isolate_answer_again_from_another_one() {
    let dev = start().await;
    // The one that fills the heap comes last: its neighbours have to answer.
    let rooms = ["/r1", "/r2", "/r3", "/r0"];
    let mut first = Value::Null;
    for room in rooms {
        let answer = ask(&dev, room).await.unwrap();
        if room == rooms[0] {
            first = answer["isolate"].clone();
        }
        assert_eq!(answer["isolate"], first, "{room} shares the isolate");
    }

    let over = ask(&dev, "/r0?mb=90").await;
    eprintln!("over the limit: {over:?}");

    let deadline = Instant::now() + Duration::from_secs(30);
    for room in rooms {
        loop {
            let (status, body) = dev.get("/worker").await;
            assert_eq!((status, body.as_str()), (200, "ok"));
            match ask(&dev, room).await {
                Ok(answer) if answer["isolate"] != first => {
                    assert!(answer["hits"].as_u64() > Some(1), "{room} lost its storage");
                    break;
                }
                other => assert!(
                    Instant::now() < deadline,
                    "{room} never came back: {other:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    // The object that did it starts over, and can grow again.
    let answer = ask(&dev, "/r0?mb=8").await.unwrap();
    assert_eq!(answer["held"], 8);
}

#[tokio::test]
async fn a_new_object_does_not_join_an_isolate_that_is_filling_up() {
    let dev = start().await;
    let first = ask(&dev, "/r0?mb=44").await.unwrap();
    let second = ask(&dev, "/r1").await.unwrap();
    assert_ne!(first["isolate"], second["isolate"]);
    // The one that was there stays where it is.
    let again = ask(&dev, "/r0").await.unwrap();
    assert_eq!(again["isolate"], first["isolate"]);
    assert_eq!(again["held"], 44);
}
