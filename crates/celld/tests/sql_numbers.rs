// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

use std::process::Stdio;
use std::time::Duration;

use celld::deploy;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

/// A number reads back as the same double, through Durable Object SQL, D1,
/// KV, and the arguments and the result of an RPC call. The Worker compares, so no JSON parser in the test can hide a loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_number_keeps_every_digit() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::write(
        root.join("wrangler.json"),
        r#"{
          "name":"numbers", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01",
          "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
          "kv_namespaces":[{"binding":"KV","id":"kv"}],
          "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
          "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
        }"#,
    )
    .unwrap();
    std::fs::write(
        root.join("index.js"),
        r#"import { DurableObject } from "cloudflare:workers";
        const numbers = [0.9084087283083261, 0.1 + 0.2, 1 / 3, -Math.PI, 1e21,
          Number.MAX_VALUE, Number.MIN_VALUE, 2.2250738585072014e-308];
        // A fixed sequence, so that a failure repeats.
        for (let seed = 1; numbers.length < 1000;) {
          seed = (seed * 48271) % 2147483647;
          const high = seed;
          seed = (seed * 48271) % 2147483647;
          numbers.push((high + seed / 2147483647) / 2147483647);
        }
        const lost = (rows) => numbers.flatMap((number, index) =>
          Object.is(rows[index]?.value, number) ? [] : [`${number} -> ${rows[index]?.value}`]);
        const wrap = (values) => values.map((value) => ({ value }));
        export class Cell extends DurableObject {
          echo(...values) { return { lost: lost(wrap(values)), values }; }
          fetch() {
            const { sql } = this.ctx.storage;
            sql.exec("CREATE TABLE numbers (id INTEGER PRIMARY KEY, value REAL)");
            numbers.forEach((number, id) =>
              sql.exec("INSERT INTO numbers VALUES (?, ?)", id, number));
            return Response.json(
              lost(sql.exec("SELECT value FROM numbers ORDER BY id").toArray()));
          }
        }
        export default {
          async fetch(request, env) {
            const stub = env.CELL.get(env.CELL.idFromName("one"));
            const cell = await stub.fetch(request);
            const echo = await stub.echo(...numbers);
            await env.KV.put("numbers", JSON.stringify(numbers), { metadata: numbers.slice(0, 20) });
            const kv = await env.KV.getWithMetadata("numbers", "json");
            await env.DB.exec("CREATE TABLE numbers (id INTEGER PRIMARY KEY, value REAL)");
            const insert = env.DB.prepare("INSERT INTO numbers VALUES (?, ?)");
            await env.DB.batch(numbers.map((number, id) => insert.bind(id, number)));
            const { results } = await env.DB.prepare("SELECT value FROM numbers ORDER BY id").all();
            return Response.json({
              sql: await cell.json(),
              d1: lost(results),
              kv: lost(wrap(kv.value)),
              metadata: lost(wrap([...kv.metadata, ...numbers.slice(20)])),
              rpcArguments: echo.lost,
              rpcResult: lost(wrap(echo.values)),
            });
          }
        };"#,
    )
    .unwrap();
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
    let built = deploy::build(&deploy::Options {
        config: Some(root.to_owned()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: deploy::VarOverrides::None,
        local_images: true,
        no_activate: false,
    })
    .unwrap();
    celld::wake_format::ensure_ready(&bucket).await.unwrap();
    deploy::write(&bucket, &built).await.unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join("node"))
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(60), async {
        let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
        let address = loop {
            let line = lines.next_line().await.unwrap().expect("the node exited");
            if let Some(address) = line.strip_prefix("celld listening on ") {
                break address.split_whitespace().next().unwrap().to_owned();
            }
        };
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let response = client.get(format!("http://{address}/")).send().await;
        response.unwrap().text().await.unwrap()
    })
    .await
    .expect("the node did not answer");
    let answer: Value = serde_json::from_str(&answer).expect(&answer);
    assert_eq!(
        answer,
        json!({
            "sql": [], "d1": [], "kv": [], "metadata": [],
            "rpcArguments": [], "rpcResult": [],
        })
    );
}
