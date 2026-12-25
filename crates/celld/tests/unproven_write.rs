// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A write that is not proven in time fails, and the error says that nobody knows whether
//! it is kept: the same words for an object, for one on another node, and for D1.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"unproven", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}],
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const TABLE = "CREATE TABLE IF NOT EXISTS kept (x)";
export default {
  async fetch(request, env) {
    const [, how, value] = new URL(request.url).pathname.split("/");
    if (!how) return new Response("ok");
    try {
      switch (how) {
        case "fetch": return await env.ROOM.getByName("a").fetch("http://room/" + value);
        case "rpc": return new Response(await env.ROOM.getByName("a").put(value));
        case "batch":
          await env.DB.batch([env.DB.prepare("INSERT INTO kept VALUES (?)").bind(value)]);
          break;
        case "exec": await env.DB.exec(`INSERT INTO kept VALUES ('${value}')`); break;
        case "query":
          await env.DB.prepare("INSERT INTO kept VALUES (?) RETURNING x").bind(value).all();
          break;
        case "d1": {
          await env.DB.exec(TABLE);
          if (value) await env.DB.prepare("INSERT INTO kept VALUES (?)").bind(value).run();
          const { results } = await env.DB.prepare("SELECT x FROM kept").all();
          return new Response(results.map((row) => row.x).join());
        }
      }
      return new Response("ok");
    } catch (error) {
      const { message, retryable, durableObjectReset } = error;
      return Response.json({ message, retryable, durableObjectReset }, { status: 500 });
    }
  },
};
export class Room extends DurableObject {
  put(value) {
    if (value === "lost") console.log("the object runs");
    const sql = this.ctx.storage.sql;
    sql.exec(TABLE);
    if (value) sql.exec("INSERT INTO kept VALUES (?)", value);
    return sql.exec("SELECT x FROM kept").toArray().map((row) => row.x).join();
  }
  fetch(request) {
    return new Response(this.put(new URL(request.url).pathname.slice(1)));
  }
}
"#;

type Log = Arc<Mutex<String>>;

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Log) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

struct Node {
    _child: Child,
    address: String,
    log: Log,
}

impl Node {
    async fn start(root: &Path, name: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_DURABILITY", "bucket")
            .env("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Log::default();
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let started = Instant::now();
        let address = loop {
            let text = log.lock().unwrap().clone();
            let mut lines = text.lines();
            if let Some(line) = lines.find_map(|line| line.strip_prefix("celld listening on ")) {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(started.elapsed().as_secs() < 90, "{text}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        Self {
            _child: child,
            address,
            log,
        }
    }

    async fn get(&self, path: &str) -> (u16, String) {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = client.get(format!("http://{}{path}", self.address));
        let response = request.send().await.unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    /// The first answer that is no error.
    async fn read(&self, path: &str) -> String {
        let started = Instant::now();
        loop {
            let (status, body) = self.get(path).await;
            if status == 200 {
                return body;
            }
            let log = self.log.lock().unwrap().clone();
            assert!(started.elapsed().as_secs() < 60, "{body}\n{log}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn sql(root: &Path, sql: &str) {
    let db = rusqlite::Connection::open(root.join("objects.sqlite3")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    db.execute_batch(sql).unwrap();
}

#[test]
fn an_unproven_write_says_that_its_fate_is_not_known() {
    static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        celld::asyncrt::set_host_handle(runtime.handle().clone());
        runtime
    });
    RUNTIME.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
        std::fs::write(root.join("index.js"), WORKER).unwrap();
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

        // The first node owns the object and the database, and the second one calls it.
        let owner = Node::start(root, "owner").await;
        assert_eq!(owner.read("/fetch/before").await, "before");
        assert_eq!(owner.read("/d1/before").await, "before");
        let other = Node::start(root, "other").await;
        assert_eq!(other.read("/fetch/").await, "before");

        for (node, path) in [
            (&owner, "/fetch/lost"),
            (&owner, "/rpc/lost"),
            (&owner, "/d1/lost"),
            (&owner, "/batch/lost"),
            (&owner, "/exec/lost"),
            (&owner, "/query/lost"),
            (&other, "/fetch/lost"),
            (&other, "/rpc/lost"),
            (&other, "/d1/lost"),
            (&other, "/batch/lost"),
            (&other, "/exec/lost"),
            (&other, "/query/lost"),
        ] {
            sql(
                root,
                "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.ltx'
                 BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
            );
            let runs = || {
                let log = owner.log.lock().unwrap();
                log.matches("the object runs").count()
            };
            let before = runs();
            let is_d1 = !["/fetch/lost", "/rpc/lost"].contains(&path);
            let (status, body) = node.get(path).await;
            assert_eq!(status, 500, "{path}: {body}");
            // Nobody sends such a call again: it would write twice.
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(runs() - before, usize::from(!is_d1), "{path}");
            let error: serde_json::Value = serde_json::from_str(&body)
                .unwrap_or_else(|_| panic!("{path} did not throw: {body}"));
            let message = error["message"].as_str().unwrap();
            let known = "the call ran, and whether its writes are kept is not known";
            assert!(message.contains(known), "{path}: {message}");
            // By these first words others know that the call can have run.
            let said = message.strip_prefix("D1_ERROR: ");
            assert_eq!(said.is_some(), is_d1, "{path}: {message}");
            let said = said.unwrap_or(message);
            let begins = "route failed: durability unproven (DurabilityUnproven): ";
            assert!(said.starts_with(begins), "{path}: {message}");
            assert_eq!(error["durableObjectReset"], true, "{path}: {body}");
            assert!(error.get("retryable").is_none(), "{path}: {body}");
            sql(root, "DROP TRIGGER refuse;");
            // Here nothing of it got through, and the object begins again without it.
            let read = if is_d1 { "/d1/" } else { "/fetch/" };
            assert_eq!(node.read(read).await, "before", "{path}");
        }
    });
}
