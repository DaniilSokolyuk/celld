// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An event that comes again by itself and never ends its turn comes to an end. Each run
//! holds an isolate with all its objects for the handler budget.

mod support;

use std::time::{Duration, Instant};

use serde_json::{json, Value};
use support::Dev;

const WORKER: &str = r#"
import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";
const spin = () => { for (;;) {} };
const wait = (ms) => new Promise((done) => setTimeout(done, ms));

export class Log extends DurableObject {
  sql = this.ctx.storage.sql;
  constructor(ctx, env) {
    super(ctx, env);
    this.sql.exec("CREATE TABLE IF NOT EXISTS runs (what TEXT, at INTEGER)");
    // An alarm finds an object that loops before its handler begins.
    if (ctx.storage.kv.get("what") === "constructor") {
      this.note("constructor");
      if (!ctx.storage.kv.get("calm")) spin();
    }
  }
  note(what) { this.sql.exec("INSERT INTO runs VALUES (?, ?)", what, Date.now()); }
  runs() { return this.sql.exec("SELECT what, at FROM runs ORDER BY rowid").toArray(); }
  async arm(what) {
    await this.ctx.storage.put("what", what);
    await this.ctx.storage.setAlarm(Date.now());
    if (what === "constructor") this.ctx.abort("the next one loops");
  }
  async alarm({ retryCount }) {
    this.note(`alarm ${retryCount}`);
    const what = await this.ctx.storage.get("what");
    if (what === "waits") { await wait(1500); this.note("ended"); }
    if (what === "later") await wait(20);
    if (what === "now" || what === "later") spin();
  }
  spin() { spin(); }
  armed() { return this.ctx.storage.getAlarm(); }
}
const log = (env, name) => env.LOG.getByName(name);

export class Flow extends WorkflowEntrypoint {
  async run({ payload }, step) {
    if (payload === "outside") { await log(this.env, payload).note("run"); spin(); }
    const before = await step.do("before", async () => {
      await log(this.env, payload).note("before");
      return "kept";
    });
    const retries = { limit: 8, delay: 100, backoff: "constant" };
    try {
      await step.do("loops", { retries }, async ({ attempt }) => {
        await log(this.env, payload).note(`attempt ${attempt}`);
        if (payload === "always" || attempt < 3) spin();
      });
    } catch (error) { return `${before}, ${error.message}`; }
    return `${before}, ended well`;
  }
}

export default {
  async fetch(request, env) {
    const [, name, call, what] = new URL(request.url).pathname.split("/");
    if (name === "send") await env.QUEUE.send("message");
    else if (name === "create") await env.FLOW.create({ id: call, params: call });
    else if (name === "status") return Response.json(await (await env.FLOW.get(call)).status());
    else return Response.json((await log(env, name)[call](what)) ?? null);
    return Response.json(null);
  },
  async queue(batch, env) {
    const [{ attempts }] = batch.messages;
    await log(env, "queue").note(`${batch.queue} ${attempts}`);
    if (batch.queue === "work") spin();
  },
  async scheduled({ scheduledTime }, env) {
    await log(env, "cron").note(String(scheduledTime));
    spin();
  },
};
"#;

async fn start(more: &str) -> Dev {
    let config = format!(
        r#"{{ "name":"again", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01",
          "durable_objects":{{"bindings":[{{"name":"LOG","class_name":"Log"}}]}},
          "migrations":[{{"tag":"v1","new_sqlite_classes":["Log"]}}],
          "workflows":[{{"binding":"FLOW","name":"flow","class_name":"Flow"}}] {more} }}"#
    );
    Dev::start(&config, WORKER, &[("CELLD_HANDLER_BUDGET_S", "2")]).await
}

/// The call can meet the end of the isolate, and then comes again.
async fn ask(dev: &Dev, path: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, body) = dev.get(path).await;
        if status == 200 {
            return serde_json::from_str(&body).unwrap();
        }
        assert!(Instant::now() < deadline, "{path}: {body}\n{}", dev.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// What ran in the object `name`, and the seconds between.
async fn runs(dev: &Dev, name: &str) -> (Vec<String>, Vec<i64>) {
    let runs = ask(dev, &format!("/{name}/runs")).await;
    let runs = runs.as_array().unwrap();
    let what = (runs.iter()).map(|run| run["what"].as_str().unwrap().to_string());
    let at: Vec<i64> = runs.iter().map(|run| run["at"].as_i64().unwrap()).collect();
    let pauses = at.windows(2).map(|pair| (pair[1] - pair[0]) / 1000);
    (what.collect(), pauses.collect())
}

/// The retries of the alarm of `name`, and those of them that count against its limit.
fn retries(dev: &Dev, name: &str) -> Option<(i64, i64)> {
    fn databases(directory: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
            let path = entry.path();
            match path.is_dir() {
                true => databases(&path, found),
                false => found.push(path),
            }
        }
    }
    let mut found = Vec::new();
    databases(&dev.project.path().join(".celld"), &mut found);
    found.iter().find_map(|path| {
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
        let db = rusqlite::Connection::open_with_flags(path, flags).ok()?;
        let actor = "SELECT 1 FROM _cf_METADATA WHERE actor_name = ?1";
        db.query_row(actor, [name], |_| Ok(())).ok()?;
        let alarm = "SELECT retry, counted_retry FROM _cf_ALARM";
        db.query_row(alarm, [], |row| Ok((row.get(0)?, row.get(1)?)))
            .ok()
    })
}

async fn retried(dev: &Dev, name: &str) -> (i64, i64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match retries(dev, name) {
            Some(retries) if retries.0 > 0 => return retries,
            seen if Instant::now() > deadline => {
                let runs = (
                    runs(dev, name).await,
                    ask(dev, &format!("/{name}/armed")).await,
                );
                panic!("{name}: {seen:?}, {runs:?}\n{}", dev.log())
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Six retries, with the pauses of any alarm that fails: more than two minutes in all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_ends_after_its_retries() {
    let dev = start("").await;
    for name in ["now", "later", "constructor"] {
        dev.get(&format!("/{name}/arm/{name}")).await;
    }
    for name in ["now", "later", "constructor"] {
        let (retry, counted) = retried(&dev, name).await;
        assert_eq!(retry, counted, "{name}\n{}", dev.log());
    }
    let deadline = Instant::now() + Duration::from_secs(200);
    // A constructor that loops lets no question through.
    while ["now", "later", "constructor"]
        .iter()
        .any(|name| retries(&dev, name).is_some())
    {
        assert!(Instant::now() < deadline, "the alarms go on\n{}", dev.log());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for name in ["now", "later"] {
        let (what, pauses) = runs(&dev, name).await;
        eprintln!("{name}: {what:?}, seconds between: {pauses:?}");
        let expected: Vec<String> = (0..7).map(|n| format!("alarm {n}")).collect();
        assert_eq!(what, expected, "{name}\n{}", dev.log());
    }
}

/// It can do nothing about what else runs in its object or in its isolate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_beside_a_loop_does_not_count() {
    let dev = start("").await;
    for name in ["same", "near", "loops"] {
        ask(&dev, &format!("/{name}/runs")).await;
    }
    for name in ["same", "near"] {
        ask(&dev, &format!("/{name}/arm/waits")).await;
    }
    for name in ["same", "near"] {
        while runs(&dev, name).await.0.is_empty() {}
    }
    tokio::join!(dev.get("/same/spin"), dev.get("/loops/spin"));
    // The loop ends the alarm of its own object, which comes again.
    assert_eq!(retried(&dev, "same").await, (1, 0), "{}", dev.log());
    for name in ["same", "near"] {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !runs(&dev, name).await.0.contains(&"ended".to_string()) {
            let counted = retries(&dev, name).map_or(0, |(_, counted)| counted);
            assert_eq!(counted, 0, "{name}\n{}", dev.log());
            assert!(Instant::now() < deadline, "{name}\n{}", dev.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    // An alarm that loops itself does count, from its first run on.
    ask(&dev, "/mine/arm/now").await;
    assert_eq!(retried(&dev, "mine").await, (1, 1), "{}", dev.log());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_gives_the_message_up_after_its_retries() {
    let dev = start(
        r#", "queues":{"producers":[{"binding":"QUEUE","queue":"work"}],
          "consumers":[{"queue":"work","max_batch_timeout":0,"max_retries":2,"retry_delay":1,"dead_letter_queue":"dead"},
                       {"queue":"dead","max_batch_timeout":0}]}"#,
    )
    .await;
    ask(&dev, "/send").await;
    let deadline = Instant::now() + Duration::from_secs(60);
    let expected = ["work 1", "work 2", "work 3", "dead 1"];
    while runs(&dev, "queue").await.0.len() < expected.len() {
        assert!(Instant::now() < deadline, "{}", dev.log());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let (what, pauses) = runs(&dev, "queue").await;
    eprintln!("queue: {what:?}, seconds between: {pauses:?}");
    assert_eq!(what, expected);
    // The retry does not wait for the end of the lease, which takes 18 seconds here.
    assert!(pauses.iter().all(|pause| *pause < 12), "{pauses:?}");
}

/// It starts twice more for one time, as after any cut, and the schedule goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cron_gives_one_time_up_and_goes_on_with_the_next() {
    let dev = start(r#", "triggers":{"crons":["* * * * *"]}"#).await;
    let deadline = Instant::now() + Duration::from_secs(150);
    let (what, pauses) = loop {
        let (what, pauses) = runs(&dev, "cron").await;
        if what.last() != what.first() {
            break (what, pauses);
        }
        assert!(Instant::now() < deadline, "{what:?}\n{}", dev.log());
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    eprintln!("cron: {what:?}, seconds between: {pauses:?}");
    let first = what.iter().filter(|time| *time == &what[0]).count();
    assert_eq!(first, 3, "{what:?}\n{}", dev.log());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_workflow_counts_the_attempts_of_its_step() {
    let dev = start("").await;
    for (id, output, attempts) in [
        ("always", json!("kept, handler exceeded 2s budget"), 9),
        ("twice", json!("kept, ended well"), 3),
        ("outside", Value::Null, 0),
    ] {
        ask(&dev, &format!("/create/{id}")).await;
        let deadline = Instant::now() + Duration::from_secs(120);
        let status = loop {
            let status = ask(&dev, &format!("/status/{id}")).await;
            if ["complete", "errored"].contains(&status["status"].as_str().unwrap()) {
                break status;
            }
            assert!(Instant::now() < deadline, "{id}: {status}\n{}", dev.log());
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        let (what, pauses) = runs(&dev, id).await;
        eprintln!("{id}: {status}\n  {what:?}, seconds between: {pauses:?}");
        let mut expected = vec!["before".to_string()];
        expected.extend((1..=attempts).map(|n| format!("attempt {n}")));
        if id == "outside" {
            expected = vec!["run".into()];
            assert_eq!(status["status"], "errored", "{status}");
            let message = status["error"]["message"].as_str().unwrap();
            assert_eq!(message, "handler exceeded 2s budget");
        } else {
            assert_eq!(status["output"], output, "{status}");
        }
        assert_eq!(what, expected, "{id}\n{}", dev.log());
    }
}
