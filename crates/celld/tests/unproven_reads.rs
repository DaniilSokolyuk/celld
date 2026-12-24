// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A reader must not see a commit that a crash can still take away. Here the
//! bucket refuses rows, so nothing that is committed from then on is durable,
//! and every answer that shows such a commit has to wait.

use std::time::Duration;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"unproven", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
export class Room extends DurableObject {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    const { storage } = this.ctx;
    switch (pathname) {
      case "/put":
        storage.kv.put("value", "old");
        break;
      // An output inside the transaction, whose commit comes a second later. The
      // event goes on after it, so it has not asked for a proof of its own.
      case "/transaction":
        await storage.transaction(async (txn) => {
          await txn.put("value", "new");
          await (await this.env.ROOM.getByName("other").fetch("http://other/")).text();
          await sleep(1000);
        });
        await sleep(60000);
        break;
      // The answer goes first, and the commit comes a second later.
      case "/later":
        this.ctx.waitUntil(sleep(1000).then(() => storage.kv.put("value", "new")));
        break;
    }
    return new Response(storage.kv.get("value") ?? "none");
  }
}
export default {
  fetch(request, env) {
    return env.ROOM.getByName("room").fetch(request);
  },
};
"#;

/// The bucket of the node.
fn execute(node: &Dev, sql: &str) {
    let state = node.project.path().join(".celld/dev/objects.sqlite3");
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE;
    let store = rusqlite::Connection::open_with_flags(state, flags).unwrap();
    store.busy_timeout(Duration::from_secs(10)).unwrap();
    store.execute_batch(sql).unwrap();
}

fn refuse_rows(node: &Dev) {
    execute(
        node,
        "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx%'
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
    );
}

/// Every object moves to a new runtime over the same database.
async fn deploy_again(node: &Dev) {
    let log = node.log();
    let internal = log
        .split_once("internal listening on ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no internal address in the log:\n{log}"));
    let reload = reqwest::Client::builder().no_proxy().build().unwrap();
    let reload = reload.post(format!("http://{internal}/reload")).send();
    assert!(reload.await.unwrap().status().is_success());
}

/// Read while nothing can be proven, and then with a bucket that takes rows.
async fn assert_waits_for_the_proof(node: &Dev) {
    let early = tokio::time::timeout(Duration::from_secs(2), node.get("/")).await;
    assert!(early.is_err(), "answered without a proof: {early:?}");
    execute(node, "DROP TRIGGER refuse");
    // The proof that failed can have reset the object to what is durable.
    let mut last = node.get("/").await;
    for _ in 0..20 {
        if last.0 == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        last = node.get("/").await;
    }
    assert_eq!(last, (200, "new".into()), "{}", node.log());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_after_an_output_of_its_transaction_is_not_shown_unproven() {
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(node.get("/put").await, (200, "old".into()));
    let url = format!("{}/transaction", node.url);
    let writer = tokio::spawn(async move { reqwest::get(url).await.is_ok() });
    tokio::time::sleep(Duration::from_millis(500)).await;
    refuse_rows(&node);
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_waits_for_the_proof(&node).await;
    writer.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_after_the_answer_is_not_shown_unproven_by_a_new_deployment() {
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(node.get("/put").await, (200, "old".into()));
    assert_eq!(node.get("/later").await, (200, "old".into()));
    refuse_rows(&node);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    deploy_again(&node).await;
    assert_waits_for_the_proof(&node).await;
}

/// Nobody read the commit before a second deployment. The runtime between them
/// wrote nothing, and that does not make the commit a proven one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_new_deployments_do_not_show_an_unproven_commit() {
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(node.get("/later").await, (200, "none".into()));
    refuse_rows(&node);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    for _ in 0..2 {
        deploy_again(&node).await;
        // The objects move one after the other, and answer nobody meanwhile.
        tokio::time::sleep(Duration::from_millis(1000)).await;
    }
    assert_waits_for_the_proof(&node).await;
}

/// What was proven before the deployment needs no second proof, so the read waits
/// for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proven_commit_is_read_at_once_after_a_new_deployment() {
    let node = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(node.get("/put").await, (200, "old".into()));
    refuse_rows(&node);
    for _ in 0..2 {
        deploy_again(&node).await;
        let read = tokio::time::timeout(Duration::from_secs(2), node.get("/")).await;
        assert_eq!(read.expect("no proof is needed"), (200, "old".into()));
    }
}
