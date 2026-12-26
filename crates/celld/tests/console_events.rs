// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A record of the console names the event that wrote it and the id of the public request
//! behind that event. An error that the application does not catch is one record.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use celld::{deploy, ws_client};
use fastwebsockets::Frame;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

const CONFIG: &str = r#"{
  "name":"events", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "triggers":{"crons":["* * * * *"]},
  "worker_loaders":[{"binding":"LOADER"}],
  "queues":{
    "producers":[{"binding":"JOBS","queue":"jobs"}],
    "consumers":[{"queue":"jobs","max_batch_timeout":0,"max_retries":0}]
  },
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
console.log("module scope");
export class Cell extends DurableObject {
  look() { return "here"; }
  async say(text) { await wait(20); console.log("rpc " + text); }
  arm() { return this.ctx.storage.setAlarm(Date.now()); }
  alarm({ retryCount }) { if (retryCount === 0) throw new Error("from alarm"); }
  fail() { throw new Error("from rpc"); }
  async fetch(request) {
    if (request.headers.get("upgrade") === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    const text = await request.text();
    if (text === "fail") throw new Error("from object");
    if (text === "fail queue") throw new Error("from queue");
    if (text === "fail through") throw new Error("through object");
    await wait(20);
    console.log("object " + text);
    this.ctx.waitUntil(wait(50).then(() => console.log("object later " + text)));
    return Response.json([...request.headers.keys()]);
  }
  webSocketMessage() { throw new Error("from message"); }
  webSocketClose() { throw new Error("from close"); }
}
const child = `export default { async fetch(request) {
  console.log("child " + await request.text());
  return new Response();
} }`;
export default {
  async fetch(request, env, ctx) {
    const cell = env.CELL.getByName("one");
    const path = new URL(request.url).pathname.slice(1);
    if (path === "look") return new Response(await cell.look());
    if (path === "socket") return cell.fetch(request);
    if (path === "arm") return new Response(await cell.arm());
    if (path === "queue") return new Response(await env.JOBS.send("job"));
    if (path === "throw") throw new Error("from fetch");
    if (path === "upload") {
      console.log("upload begins");
      ctx.waitUntil(wait(1500).then(() => console.log("upload is over")));
      // The body goes to an object on another node too, which reads its half of it.
      const [here, there] = request.body.tee();
      const far = cell.fetch("http://cell", { method: "POST", body: there });
      const length = (await new Response(here).text()).length;
      await far;
      return new Response(length);
    }
    if (path === "words") throw "only words";
    if (path === "head") throw new RangeError("from " + request.method);
    if (path === "forms") {
      console.warn(`{"level":"info","tag":"structured","big":12345678901234567890123}`);
      console.error("said", new Error("as an argument"), { a: 1 });
      return new Response();
    }
    if (path === "later") { await wait(5); null.x; }
    if (path === "nothing") return Response.error();
    if (path === "lost") {
      // One is awaited after it has failed, and one never.
      const late = (async () => { throw new Error("awaited late"); })();
      (async () => { await wait(5); throw new Error("from nobody"); })();
      cell.fail();
      await wait(50);
      return new Response(await late.catch((error) => error.message));
    }
    if (path === "through") return cell.fetch("http://cell", { method: "POST", body: "fail through" });
    if (path === "method") return new Response(await cell.fail());
    if (path === "caught") {
      const errors = [];
      await cell.fail().catch((error) => errors.push(error.message));
      await cell.fetch("http://cell", { method: "POST", body: "fail" })
        .catch((error) => errors.push(error.message));
      return Response.json(errors);
    }
    console.log("worker " + path);
    ctx.waitUntil(wait(50).then(() => console.log("worker later " + path)));
    await wait(10);
    const headers = {
      "x-ray": "forged", "x-cells-console-request-id": "forged",
    };
    const [seen] = await Promise.all([
      cell.fetch("http://cell", { method: "POST", body: path, headers }),
      cell.say(path),
      env.LOADER.get("child", () => ({
        compatibilityDate: "2026-01-01", mainModule: "child.js", modules: { "child.js": child },
      })).getEntrypoint().fetch("http://child", { method: "POST", body: path }),
    ]);
    console.log({ said: "own " + path, request_id: "forged", worker_event: "forged" });
    console.log("large " + path + "x".repeat(70000));
    return seen;
  },
  async queue(batch, env) {
    console.log("queue");
    await env.CELL.getByName("one").fetch("http://cell", { method: "POST", body: "fail queue" });
  },
  async scheduled(controller) { await wait(5); throw new Error("from cron"); },
};
"#;

/// The records of all nodes.
type Lines = Arc<Mutex<Vec<Value>>>;

async fn node(root: &Path, name: &str, lines: &Lines) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root)
        .args(["--no-control-plane", "--bucket", "celld-dev"])
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
        .env("CELLD_WATCH", root.join(name))
        .env("CELLD_NODE", name)
        .env("CELLD_CONSOLE_JSON", "1")
        .env("CELLD_REQUEST_ID_HEADER", "X-Ray")
        .env("RUST_LOG", "warn,cell_console=info")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let address = loop {
        let line = output.next_line().await.unwrap();
        let line = line.unwrap_or_else(|| panic!("node {name} exited before listening"));
        if let Some(address) = line.strip_prefix("celld listening on ") {
            break address.split_whitespace().next().unwrap().to_owned();
        }
    };
    let lines = lines.clone();
    tokio::spawn(async move {
        while let Ok(Some(line)) = output.next_line().await {
            match serde_json::from_str::<Value>(&line) {
                Ok(record) => lines.lock().unwrap().push(record),
                Err(_) => eprintln!("{line}"),
            }
        }
    });
    (child, address)
}

async fn get(address: &str, path: &str, id: &str) -> (u16, String) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let request = client.get(format!("http://{address}/{path}"));
    // The second header is one of celld, which no visitor can set.
    let request = request
        .header("x-ray", id)
        .header("x-cells-console-request-id", "forged");
    let answer = request.send().await.unwrap();
    (answer.status().as_u16(), answer.text().await.unwrap())
}

fn with(lines: &Lines, text: &str) -> Vec<Value> {
    let lines = lines.lock().unwrap();
    let has = |line: &&Value| {
        let message = line["message"].as_str().or(line["said"].as_str());
        message.is_some_and(|message| message.contains(text))
    };
    lines.iter().filter(has).cloned().collect()
}

/// The one record with `text`, after a wait for a second one.
async fn only(lines: &Lines, text: &str, within: Duration) -> Value {
    let deadline = Instant::now() + within;
    while with(lines, text).is_empty() {
        assert!(
            Instant::now() < deadline,
            "{text}: {:?}",
            lines.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut found = with(lines, text);
    if text == "from cron" {
        // The full minute can come long before this look, and a cron that fails is tried
        // again after 4 s and 8 s.
        found.truncate(1);
    }
    assert_eq!(found.len(), 1, "{text}: {found:?}");
    found.remove(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_names_its_event_on_each_node() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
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
    let lines = Lines::default();
    let (_owner, first) = node(root, "owner", &lines).await;
    assert_eq!(get(&first, "look", "").await.1, "here");
    let (_caller, second) = node(root, "caller", &lines).await;
    let soon = Duration::from_secs(20);

    // Nothing of the module scope belongs to a request.
    for line in with(&lines, "module scope") {
        assert_eq!(
            (&line["request_id"], &line["worker_event"]),
            (&Value::Null, &Value::Null)
        );
    }

    // Two at once on the second node, with the object on the first one.
    let (one, two) = tokio::join!(get(&second, "one", "id-1"), get(&second, "two", "id-2"));
    for (answer, name, id) in [(one, "one", "id-1"), (two, "two", "id-2")] {
        assert_eq!(answer.0, 200, "{answer:?}");
        assert!(!answer.1.contains("x-cells"), "{answer:?}");
        for (text, event) in [
            ("worker", json!({"type": "fetch"})),
            ("worker later", json!({"type": "fetch"})),
            ("child", json!({"type": "fetch"})),
            ("own", json!({"type": "fetch"})),
            ("large", json!({"type": "fetch"})),
            ("object", json!({"type": "fetch", "class": "Cell"})),
            ("object later", json!({"type": "fetch", "class": "Cell"})),
            (
                "rpc",
                json!({"type": "rpc", "name": "say", "class": "Cell"}),
            ),
        ] {
            let record = only(&lines, &format!("{text} {name}"), soon).await;
            assert_eq!(record["request_id"], id, "{record}");
            assert_eq!(record["worker_event"], event, "{record}");
            if text == "own" {
                let forged = json!({"request_id": "forged", "worker_event": "forged"});
                assert_eq!(record["worker_fields"], forged);
            }
            assert_eq!(
                record["truncated"],
                json!((text == "large").then_some(true))
            );
        }
    }

    // Each kind of handler.
    assert_eq!(get(&second, "throw", "id-3").await.0, 500);
    assert_eq!(get(&second, "later", "id-4").await.0, 500);
    assert_eq!(get(&second, "nothing", "id-5").await.0, 500);
    let (_, caught) = get(&second, "caught", "id-6").await;
    // The text that an object's fetch() gives its caller has more around it.
    assert!(caught.starts_with(r#"["from rpc",""#) && caught.contains("from object"));
    get(&second, "arm", "id-7").await;
    get(&second, "queue", "id-8").await;
    let connected = ws_client::connect(&format!("ws://{second}/socket"), Default::default()).await;
    let mut client = connected.ok().expect("the socket opens");
    let frame = Frame::text(b"hello".to_vec().into());
    client.socket.write_frame(frame).await.unwrap();
    only(&lines, "from message", soon).await;
    let close = Frame::close(1000, b"");
    client.socket.write_frame(close).await.unwrap();
    for (text, id, event) in [
        ("from fetch", Some("id-3"), json!({"type": "fetch"})),
        ("reading 'x'", Some("id-4"), json!({"type": "fetch"})),
        (
            "from object",
            Some("id-6"),
            json!({"type": "fetch", "class": "Cell"}),
        ),
        (
            "from alarm",
            None,
            json!({"type": "alarm", "class": "Cell"}),
        ),
        (
            "from message",
            None,
            json!({"type": "websocket", "name": "message", "class": "Cell"}),
        ),
        (
            "from close",
            None,
            json!({"type": "websocket", "name": "close", "class": "Cell"}),
        ),
        (
            "from cron",
            None,
            json!({"type": "scheduled", "name": "* * * * *"}),
        ),
    ] {
        let record = only(&lines, text, Duration::from_secs(90)).await;
        assert_eq!(record["severity"], "ERROR", "{record}");
        assert_eq!(record["request_id"], json!(id), "{record}");
        assert_eq!(record["worker_event"], event, "{record}");
        let message = record["message"].as_str().unwrap();
        assert!(message.contains("\n    at "), "{message}");
        if text != "from cron" {
            assert!(message.starts_with("Uncaught "), "{message}");
        }
    }
    // The object threw, and the queue handler let it through.
    let mut queue = with(&lines, "from queue");
    queue.sort_by_key(|line| line["worker_event"]["remote"] == true);
    let events: Vec<_> = queue
        .iter()
        .map(|line| line["worker_event"].clone())
        .collect();
    let expected = [
        json!({"type": "fetch", "class": "Cell"}),
        json!({"type": "queue", "name": "jobs", "remote": true}),
    ];
    assert_eq!(events, expected);
    let of_no_answer = |line: &&Value| line["request_id"] == "id-5" && line["severity"] == "ERROR";
    let all = lines.lock().unwrap().clone();
    assert_eq!(all.iter().filter(of_no_answer).count(), 1, "{all:?}");
    // The caller of the method caught it.
    assert!(with(&lines, "from rpc").is_empty());

    // What was thrown is no Error, and what failed had no body to say so.
    assert_eq!(get(&second, "words", "id-12").await.0, 500);
    let words = only(&lines, "only words", soon).await;
    assert_eq!(words["message"], "Uncaught only words");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let head = client.head(format!("http://{second}/head"));
    let head = head.header("x-ray", "id-13").send().await.unwrap();
    assert_eq!(head.status(), 500);
    let head = only(&lines, "from HEAD", soon).await;
    assert_eq!(
        (&head["request_id"], &head["severity"]),
        (&json!("id-13"), &json!("ERROR"))
    );

    // A client that goes away in the middle of its upload is no error of the application.
    let mut upload = tokio::net::TcpStream::connect(&second).await.unwrap();
    let head =
        "POST /upload HTTP/1.1\r\nhost: a\r\nx-ray: id-15\r\ncontent-length: 4000000\r\n\r\n";
    upload.write_all(head.as_bytes()).await.unwrap();
    upload.write_all(&[b'a'; 100_000]).await.unwrap();
    only(&lines, "upload begins", soon).await;
    drop(upload);
    only(&lines, "upload is over", soon).await;
    let all = lines.lock().unwrap().clone();
    let failed = |line: &&Value| line["request_id"] == "id-15" && line["severity"] == "ERROR";
    let failed: Vec<_> = all.iter().filter(failed).collect();
    assert!(failed.is_empty(), "{failed:?}");

    // Fields of the application stay as they are, and a request without an id has none.
    for id in ["id-14", "has a space"] {
        lines.lock().unwrap().clear();
        get(&second, "forms", id).await;
        let said = only(&lines, "said Error: as an argument", soon).await;
        assert!(
            said["message"].as_str().unwrap().ends_with(r#"{"a":1}"#),
            "{said}"
        );
        let all = lines.lock().unwrap().clone();
        let structured = all.iter().find(|line| line["tag"] == "structured").unwrap();
        assert_eq!(structured["severity"], "WARNING");
        assert!(
            structured.to_string().contains("1.2345678901234568e"),
            "{structured}"
        );
        for line in [&said, structured] {
            let expected = if id == "id-14" {
                json!(id)
            } else {
                Value::Null
            };
            assert_eq!(line["request_id"], expected, "{line}");
        }
    }
    lines.lock().unwrap().clear();

    // Nobody awaits two promises. One that is awaited late is no error.
    assert_eq!(get(&second, "lost", "id-11").await.1, "awaited late");
    let lost = only(&lines, "from nobody", soon).await;
    let message = lost["message"].as_str().unwrap();
    assert!(
        message.starts_with("Uncaught (in promise) Error"),
        "{message}"
    );
    assert_eq!(
        (&lost["request_id"], &lost["severity"]),
        (&json!("id-11"), &json!("ERROR"))
    );
    let call = only(&lines, "from rpc", soon).await;
    assert_eq!(call["request_id"], "id-11");
    assert_eq!(
        call["worker_event"],
        json!({"type": "fetch", "remote": true})
    );
    assert!(with(&lines, "awaited late").is_empty());
    lines.lock().unwrap().clear();

    // The object throws through its Worker, and so does a method of it.
    assert_eq!(get(&second, "through", "id-9").await.0, 500);
    assert_eq!(get(&second, "method", "id-10").await.0, 500);
    let method = only(&lines, "from rpc", soon).await;
    assert_eq!(method["request_id"], "id-10");
    assert_eq!(
        method["worker_event"],
        json!({"type": "fetch", "remote": true})
    );
    let mut through = with(&lines, "through object");
    through.sort_by_key(|line| line["worker_event"]["remote"] == true);
    let events: Vec<_> = through.iter().map(|line| &line["worker_event"]).collect();
    let expected = [
        json!({"type": "fetch", "class": "Cell"}),
        json!({"type": "fetch", "remote": true}),
    ];
    assert_eq!(events, expected.iter().collect::<Vec<_>>());
    assert!(through.iter().all(|line| line["request_id"] == "id-9"));
}

#[tokio::test]
async fn a_module_that_does_not_load_says_why() {
    let root = tempfile::tempdir().unwrap();
    let script = root.path().join("worker.js");
    std::fs::write(
        &script,
        "export default {}; throw new Error('at the start');",
    )
    .unwrap();
    let node = Command::new(env!("CARGO_BIN_EXE_celld"))
        .current_dir(root.path())
        .args(["--no-control-plane", "--listen", "127.0.0.1:0"])
        .env_clear()
        .env("CELLD_TEST_SCRIPT_PATH", script)
        .env("CELLD_TEST_SCRIPT_NAME", "broken")
        .env("CELLD_CONSOLE_JSON", "1")
        .env("RUST_LOG", "warn,cell_console=info")
        .kill_on_drop(true)
        .output();
    let node = tokio::time::timeout(Duration::from_secs(30), node);
    let node = node.await.expect("the node ends").unwrap();
    let output = String::from_utf8_lossy(&node.stdout);
    let records: Vec<Value> = output
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert_eq!(records.len(), 1, "{output}");
    assert_eq!(records[0]["worker"], "broken");
    assert_eq!(records[0]["severity"], "ERROR");
    assert_eq!(records[0]["worker_event"], json!({"type": "startup"}));
    let message = records[0]["message"].as_str().unwrap();
    assert!(message.contains("at the start"), "{message}");
}
