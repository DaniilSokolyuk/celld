// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `/data/<cell>` on the internal listener, against real nodes and their bucket.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[path = "data_api/import.rs"]
mod import;
#[path = "data_api/restore.rs"]
mod restore;
#[allow(dead_code)]
#[path = "support/s3_of_database.rs"]
mod s3;
#[path = "data_api/sql.rs"]
mod sql;

#[path = "data_api/idle.rs"]
mod idle;
#[path = "data_api/leave.rs"]
mod leave;
#[path = "data_api/opened.rs"]
mod opened;

const CONFIG: &str = r#"{
  "name":"data", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "compatibility_flags":["sqlite_vec"],
  "d1_databases":[
    {"binding":"DB","database_name":"db","database_id":"db"},
    {"binding":"COPY","database_name":"copy","database_id":"copy"},
    {"binding":"AGAIN","database_name":"again","database_id":"again"}
  ],
  "queues":{
    "producers":[{"binding":"QUEUE","queue":"q"}],
    "consumers":[{"queue":"q","max_batch_timeout":0}]
  },
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// Answers with the scope of the object, which has counted its constructions.
const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/rows") {
      const { results } = await env.AGAIN.prepare("SELECT * FROM kept ORDER BY 1").all();
      return Response.json(results);
    }
    if (new URL(request.url).pathname === "/exec") {
      try {
        return Response.json(await env.AGAIN.exec(await request.text()));
      } catch (error) {
        return new Response(error.message, { status: 409 });
      }
    }
    if (new URL(request.url).pathname === "/later") {
      await env.QUEUE.send("word", { delaySeconds: 5 });
    }
    return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request);
  },
  queue: (batch, env) =>
    env.ROOM.get(env.ROOM.idFromName("one")).fetch("http://room/heard?of=queue"),
};
export class Room {
  constructor(state) {
    this.state = state;
    this.id = state.id.toString();
    this.storage = state.storage;
    this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS heard (of)");
    this.sql.exec("CREATE TABLE IF NOT EXISTS built (x)");
    this.sql.exec("INSERT INTO built VALUES (1)");
  }
  heard(of) { this.sql.exec("INSERT INTO heard VALUES (?)", of); }
  async alarm() {
    if (!(await this.storage.get("rings"))) return this.heard("alarm");
    this.sql.exec("INSERT INTO built VALUES (1)");
    if (await this.storage.get("once")) return;
    await this.storage.setAlarm(Date.now() + 200);
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (["/ring", "/once"].includes(url.pathname)) await this.storage.put("rings", true);
    if (url.pathname === "/ring") await this.storage.setAlarm(Date.now() + 200);
    if (url.pathname === "/once") {
      await this.storage.put("once", true);
      await this.storage.setAlarm(Date.now() + 3000);
    }
    if (url.pathname === "/fill") {
      this.sql.exec("CREATE TABLE IF NOT EXISTS big (id INTEGER PRIMARY KEY, body TEXT)");
      this.sql.exec(`INSERT INTO big (body)
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
        SELECT hex(randomblob(500)) FROM n`, Number(url.searchParams.get("rows")));
    }
    if (url.pathname === "/keep") {
      const twice = { a: 1 };
      const me = { me: null, name: "me" };
      me.me = me;
      const values = {
        text: "Zoë 日本", half: "\ud800", list: [1, , 1.5, -0, NaN, Infinity], big: -(2n ** 70n),
        date: new Date(5), map: new Map([["a", new Set([1, "x"])]]), nothing: undefined,
        pattern: /a+/gi, bytes: new Uint8Array([0, 255]), words: new Uint16Array([1, 2]),
        failed: new TypeError("no"), twice: [twice, twice], me, dollar: { $: 1 }, 7: "seven",
      };
      for (const [key, value] of Object.entries(values)) this.storage.kv.put(key, value);
    }
    if (url.pathname === "/kept") {
      const show = (value, seen = []) => {
        if (typeof value === "bigint") return `${value}n`;
        if (Object.is(value, -0)) return "-0";
        if (typeof value === "string") return JSON.stringify(value);
        if (typeof value !== "object" || value === null) return String(value) + typeof value;
        if (seen.includes(value)) return `again ${seen.indexOf(value)}`;
        seen.push(value);
        const kind = value.constructor.name;
        if (value instanceof Date) return `${kind} ${value.getTime()}`;
        if (value instanceof RegExp) return String(value);
        if (value instanceof Error) return `${kind} ${value.name} ${value.message}`;
        const inner = value instanceof Map || value instanceof Set ? [...value] : Object.entries(value);
        return `${kind}(${inner.map((x) => (Array.isArray(x) ? x.map((y) => show(y, seen)) : show(x, seen))).join()})`;
      };
      const kept = [...this.storage.kv.list()].map(([key, value]) => `${key}=${show(value)}`);
      return Response.json(kept);
    }
    if (url.pathname === "/block") {
      const count = () => this.sql.exec("SELECT count(*) AS n FROM built").one().n;
      return this.state.blockConcurrencyWhile(async () => {
        const before = count();
        await new Promise((done) => setTimeout(done, Number(url.searchParams.get("ms"))));
        return new Response(`${before} ${count()}`);
      });
    }
    if (url.pathname === "/word") {
      const now = [await this.storage.get("word"), this.storage.kv.get("word")];
      this.word ??= now[0];
      return new Response([...now, this.word].join());
    }
    if (url.pathname === "/later") await this.storage.setAlarm(Date.now() + 5000);
    if (url.pathname === "/heard") this.heard(url.searchParams.get("of"));
    if (url.pathname === "/heard-of") {
      const heard = this.sql.exec("SELECT of FROM heard ORDER BY of").toArray();
      return new Response(heard.map(({ of }) => of).join());
    }
    const { n } = this.sql.exec("SELECT count(*) AS n FROM built").one();
    return new Response(`Room:${this.id} ${n}`);
  }
}"#;

struct Fleet {
    root: tempfile::TempDir,
    s3: s3::S3,
    http: reqwest::Client,
}

struct Node {
    process: Child,
    public: String,
    internal: String,
}

impl Fleet {
    async fn deployed() -> Self {
        Self::deployed_with(CONFIG, WORKER).await
    }

    async fn deployed_with(config: &str, worker: &str) -> Self {
        let fleet = Self {
            root: tempfile::tempdir().unwrap(),
            s3: s3::S3::serve().await,
            http: reqwest::Client::new(),
        };
        std::fs::write(fleet.root.path().join("wrangler.json"), config).unwrap();
        fleet.token("first\n");
        fleet.deploy(worker).await;
        fleet
    }

    async fn deploy(&self, worker: &str) {
        std::fs::write(self.root.path().join("index.js"), worker).unwrap();
        let deployed = self.command("cli", &["deploy", "."]).output().await;
        let deployed = deployed.unwrap();
        let stderr = String::from_utf8_lossy(&deployed.stderr);
        assert!(deployed.status.success(), "{stderr}");
    }

    fn token(&self, text: &str) {
        std::fs::write(self.root.path().join("token"), text).unwrap();
    }

    fn command(&self, name: &str, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command
            .current_dir(self.root.path())
            .args(args)
            .args(["--bucket", s3::BUCKET])
            .env_clear()
            .env("CELLD_WATCH", self.root.path().join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_MAX_RSS_MB", "0")
            .env("RUST_LOG", "error")
            .envs(self.s3.env())
            .kill_on_drop(true);
        command
    }

    fn node_command(&self, name: &str) -> Command {
        let mut command = self.command(name, &["--no-control-plane"]);
        command
            .args(["--listen", "127.0.0.1:0"])
            .stdout(Stdio::piped());
        command
    }

    async fn node(&self, name: &str) -> Node {
        self.node_with(name, &[]).await
    }

    async fn node_with(&self, name: &str, env: &[(&str, &str)]) -> Node {
        let mut command = self.node_command(name);
        command.envs(env.iter().copied());
        command.env("CELLD_DATA_TOKEN_FILE", self.root.path().join("token"));
        Self::start(command).await
    }

    async fn start(mut command: Command) -> Node {
        let mut process = command.spawn().unwrap();
        let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
        let listens = async {
            let (mut public, mut internal) = (None, None);
            while public.is_none() || internal.is_none() {
                let line = lines.next_line().await.unwrap().expect("the node exited");
                let address = |prefix| {
                    let rest: Option<&str> = line.strip_prefix(prefix);
                    rest.map(|rest| rest.split_whitespace().next().unwrap().to_owned())
                };
                public = public.or(address("celld listening on "));
                internal = internal.or(address("celld internal listening on "));
            }
            (public.unwrap(), internal.unwrap())
        };
        let listens = tokio::time::timeout(Duration::from_secs(60), listens).await;
        let (public, internal) = listens.expect("no node");
        let url = |address: String| match address.starts_with("http") {
            true => address,
            false => format!("http://{address}"),
        };
        Node {
            process,
            public: url(public),
            internal: url(internal),
        }
    }

    /// The scope of the object, and how often it was constructed.
    async fn visit(&self, node: &Node) -> (String, u32) {
        let answer = self.http.get(&node.public).send().await.unwrap();
        let text = answer.text().await.unwrap();
        let (scope, built) = text.split_once(' ').expect(&text);
        (scope.to_owned(), built.parse().unwrap())
    }

    async fn get(&self, node: &Node, path: &str, token: Option<&str>) -> (u16, Value) {
        let mut request = self.http.get(format!("{}{path}", node.internal));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let answer = request.send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap())
    }

    /// Write rows of 1000 characters.
    async fn fill(&self, node: &Node, rows: u32) {
        let url = format!("{}/fill?rows={rows}", node.public);
        let answer = self.http.get(url).send().await.unwrap();
        assert_eq!(answer.status(), 200, "{}", answer.text().await.unwrap());
    }

    async fn export(&self, node: &Node, scope: &str, query: &str) -> reqwest::Response {
        let url = format!("{}/data/{scope}/export{query}", node.internal);
        let answer = self.http.get(url).bearer_auth("first").send().await;
        answer.unwrap()
    }

    async fn evict(&self, node: &Node, scope: &str) -> u16 {
        let request = self.http.post(format!("{}/evict/{scope}", node.internal));
        request.send().await.unwrap().status().as_u16()
    }

    async fn reload(&self, node: &Node) -> u16 {
        let request = self.http.post(format!("{}/reload", node.internal));
        request.send().await.unwrap().status().as_u16()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_token_opens_the_paths_and_changes_with_a_reload() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let (scope, _) = fleet.visit(&node).await;
    let path = format!("/data/{scope}");

    let denied = json!({"error": "a valid token is required", "state": "not_run"});
    for token in [None, Some("other"), Some("firs"), Some("first1"), Some("")] {
        assert_eq!(fleet.get(&node, &path, token).await, (401, denied.clone()));
    }
    let (status, body) = fleet.get(&node, &path, Some("first")).await;
    assert_eq!((status, &body["node"]), (200, &json!("node")), "{body}");
    assert!(body["bytes"].as_u64().unwrap() >= 4096, "{body}");

    // The application has no such path.
    let public = fleet.http.get(format!("{}{path}", node.public));
    let public = public.bearer_auth("first").send().await.unwrap();
    assert!(public.text().await.unwrap().starts_with("Room:"));

    fleet.token("second");
    assert_eq!(fleet.get(&node, &path, Some("second")).await.0, 401);
    assert_eq!(fleet.reload(&node).await, 200);
    assert_eq!(fleet.get(&node, &path, Some("first")).await.0, 401);
    assert_eq!(fleet.get(&node, &path, Some("second")).await.0, 200);
    fleet.token(" \n");
    assert_eq!(fleet.reload(&node).await, 422);
    assert_eq!(fleet.get(&node, &path, Some("second")).await.0, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_a_token_file_has_no_such_path() {
    let fleet = Fleet::deployed().await;
    let node = Fleet::start(fleet.node_command("node")).await;
    let (scope, _) = fleet.visit(&node).await;
    let path = format!("/data/{scope}");
    let unknown = (404, json!({"error": "not_found"}));
    assert_eq!(fleet.get(&node, &path, Some("first")).await, unknown);
    assert_eq!(fleet.get(&node, "/nowhere", None).await, unknown);

    fleet.token("");
    let mut empty = fleet.node_command("other");
    empty.env("CELLD_DATA_TOKEN_FILE", fleet.root.path().join("token"));
    let ended = tokio::time::timeout(Duration::from_secs(60), empty.output()).await;
    let ended = ended.expect("the node runs").unwrap();
    let stderr = String::from_utf8_lossy(&ended.stderr);
    assert!(
        !ended.status.success() && stderr.contains("must hold one token"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cell_that_does_not_exist_stays_that_way() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let missing = format!("Room:{}", "a".repeat(64));
    let (status, body) = fleet
        .get(&node, &format!("/data/{missing}"), Some("first"))
        .await;
    assert_eq!((status, &body["error"]), (404, &json!("no such cell")));
    assert_eq!(body["state"], "not_run");
    assert_eq!(fleet.s3.keys(&format!("cells/{missing}")), [""; 0]);
    for (path, status) in [
        ("/data/", 400),
        ("/data/Room", 400),
        ("/data/Room:a/x", 404),
    ] {
        assert_eq!(
            fleet.get(&node, path, Some("first")).await.0,
            status,
            "{path}"
        );
    }
}

/// The node that is asked is not the owner, and then the owner is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_node_answers_and_the_object_is_not_constructed() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let (scope, built) = fleet.visit(&owner).await;
    assert_eq!(built, 1);
    let other = fleet.node("other").await;
    let path = format!("/data/{scope}");
    let (status, body) = fleet.get(&other, &path, Some("first")).await;
    assert_eq!((status, &body["node"]), (200, &json!("owner")), "{body}");

    // Reading from outside asks the bucket for the record of the cell, and writes nothing
    // about it. The cell is idle, so nobody else does.
    tokio::time::sleep(Duration::from_secs(2)).await;
    fleet.s3.take_calls();
    for _ in 0..5 {
        assert_eq!(fleet.get(&owner, &path, Some("first")).await.0, 200);
        assert_eq!(fleet.get(&other, &path, Some("first")).await.0, 200);
    }
    let cell = format!("cells/{scope}");
    let calls = fleet.s3.take_calls();
    let calls: Vec<_> = (calls.iter().filter(|call| call.key.starts_with(&cell)))
        .map(|call| (call.op, call.key.clone()))
        .collect();
    assert_eq!(calls, vec![("GET", format!("{cell}/own.json")); 5]);

    drop(owner);
    let (status, body) = fleet.get(&other, &path, Some("first")).await;
    assert_eq!((status, &body["node"]), (200, &json!("other")), "{body}");
    // This visit constructs it for the second time, and the request before it did not.
    assert_eq!(fleet.visit(&other).await, (scope, 2));
}

/// More than the buffers between a node and its client hold.
const MANY: u32 = 30_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_is_one_state_while_the_application_writes() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let (scope, _) = fleet.visit(&owner).await;
    fleet.fill(&owner, MANY).await;
    let other = fleet.node("other").await;

    let mut answer = fleet.export(&other, &scope, "").await;
    assert_eq!(answer.status(), 200);
    let mut sql = answer.chunk().await.unwrap().unwrap().to_vec();
    for _ in 0..20 {
        let started = std::time::Instant::now();
        fleet.fill(&owner, 1).await;
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    while let Some(chunk) = answer.chunk().await.unwrap() {
        sql.extend(chunk);
    }
    let sql = String::from_utf8(sql).unwrap();
    let end = format!("-- complete: 3 tables, {} rows", MANY + 1);
    assert_eq!(sql.lines().last(), Some(&*end));

    let copy = rusqlite::Connection::open_in_memory().unwrap();
    copy.execute_batch(&format!("BEGIN;\n{sql}COMMIT;"))
        .unwrap();
    let count = |sql: &str| copy.query_row(sql, [], |row| row.get::<_, u32>(0)).unwrap();
    assert_eq!(
        count("SELECT count(*) FROM big WHERE length(body) = 1000"),
        MANY
    );
    assert_eq!(count("SELECT count(*) FROM sqlite_schema"), 3);

    let one = fleet.export(&other, &scope, "?table=built&schema=0").await;
    let one = one.text().await.unwrap();
    assert!(one.ends_with("-- complete: 1 tables, 1 rows\n"), "{one}");
    for query in ["?table=nowhere", "?schema=0&data=0", "?schema=yes"] {
        let refused = fleet.export(&other, &scope, query).await;
        assert_eq!(refused.status(), 400, "{query}");
        assert_eq!(refused.json::<Value>().await.unwrap()["state"], "failed");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_leaves_sets_the_cell_free() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let (scope, _) = fleet.visit(&owner).await;
    fleet.fill(&owner, MANY).await;
    let other = fleet.node("other").await;
    for node in [&owner, &other] {
        fleet.visit(node).await;
        let mut answer = fleet.export(node, &scope, "").await;
        answer.chunk().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fleet.evict(&owner, &scope).await, 409);
        drop(answer);
        let left = std::time::Instant::now();
        while fleet.evict(&owner, &scope).await != 200 {
            assert!(left.elapsed() < Duration::from_secs(5));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_reader_ends_at_the_limits() {
    let fleet = Fleet::deployed().await;
    for (name, limit, rows, reason) in [
        (
            "a",
            ("CELLD_DATA_READ_WAL_MB", "2"),
            // The first of these go where the WAL has room from before.
            MANY + 5000,
            "wrote more than",
        ),
        (
            "b",
            ("CELLD_DATA_READ_TIMEOUT_S", "2"),
            1,
            "took longer than",
        ),
    ] {
        let mut node = fleet.node_with(name, &[limit]).await;
        let (scope, _) = fleet.visit(&node).await;
        fleet.fill(&node, MANY).await;
        let answer = fleet.export(&node, &scope, "").await;
        fleet.fill(&node, rows).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let sql = answer.text().await.unwrap();
        let end = sql.lines().last().unwrap();
        assert!(
            end.starts_with("-- not complete: ") && end.contains(reason),
            "{end}"
        );
        assert_eq!(fleet.evict(&node, &scope).await, 200);
        node.process.kill().await.unwrap();
    }
}

/// The caller of an export does not read on. The node gives it the time of its handlers,
/// and then the cell can go to another node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_stops_ends_an_export() {
    let fleet = Fleet::deployed().await;
    // The handlers have five eighths of this.
    let env = [("CELLD_SHUTDOWN_TOTAL_MS", "16000")];
    let mut node = fleet.node_with("a", &env).await;
    let (scope, _) = fleet.visit(&node).await;
    fleet.fill(&node, MANY).await;
    let answer = fleet.export(&node, &scope, "").await;
    let (bucket, record) = (fleet.s3.open(), format!("cells/{scope}/own.json"));
    let (before, _) = bucket.get(&record).await.unwrap().unwrap();
    let pid = node.process.id().unwrap().to_string();
    let begun = std::time::Instant::now();
    let sent = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status();
    assert!(sent.unwrap().success());
    loop {
        let now = bucket.get(&record).await.unwrap();
        if now.is_none_or(|(now, _)| now != before) {
            break;
        }
        assert!(begun.elapsed().as_millis() < 12_500, "it holds the cell");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("the cell was free after {:?}", begun.elapsed());
    let ended = tokio::time::timeout(Duration::from_secs(20), node.process.wait()).await;
    assert!(ended.expect("it does not stop").unwrap().success());
    // What the caller has is not taken for the whole database.
    if let Ok(sql) = answer.text().await {
        assert!(
            !sql.contains("\n-- complete: "),
            "it says that it is complete"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owner_that_is_killed_leaves_no_complete_answer() {
    let fleet = Fleet::deployed().await;
    let bucket = [("CELLD_DURABILITY", "bucket")];
    let mut owner = fleet.node_with("owner", &bucket).await;
    let (scope, _) = fleet.visit(&owner).await;
    fleet.fill(&owner, MANY).await;
    let other = fleet.node_with("other", &bucket).await;

    let mut answer = fleet.export(&other, &scope, "").await;
    answer.chunk().await.unwrap().unwrap();
    // The answer waits for the proof of a write, and that for the bucket.
    let cell = format!("cells/{scope}/ltx");
    fleet
        .s3
        .misbehave(move |call| match call.key.starts_with(&cell) {
            true => s3::Fault::Slow(Duration::from_secs(60)),
            false => s3::Fault::None,
        });
    let path = format!("/data/{scope}");
    let write = fleet
        .http
        .get(format!("{}/fill?rows=1", owner.public))
        .send();
    let question = fleet.get(&other, &path, Some("first"));
    let kill = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        owner.process.kill().await.unwrap();
    };
    let write = async {
        tokio::time::timeout(Duration::from_secs(5), write)
            .await
            .ok();
    };
    let question = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        question.await
    };
    let (_, (status, body), ()) = tokio::join!(write, question, kill);
    assert_eq!((status, &body["state"]), (502, &json!("unknown")), "{body}");
    let mut text = Vec::new();
    while let Ok(Some(chunk)) = answer.chunk().await {
        text.extend(chunk);
    }
    assert!(!String::from_utf8_lossy(&text).contains("-- complete"));
}

/// Holds what an application can put into a D1 database.
const DATABASE: &str = r#"
CREATE TABLE egg (id INTEGER PRIMARY KEY AUTOINCREMENT, hen REFERENCES hen(id));
CREATE TABLE hen (id INTEGER PRIMARY KEY, egg REFERENCES egg(id), name TEXT NOT NULL);
CREATE TABLE area (w INTEGER, h INTEGER, both INTEGER GENERATED ALWAYS AS (w * h) STORED);
CREATE TABLE long (id INTEGER PRIMARY KEY, body TEXT CHECK (length(body) > 9));
CREATE VIRTUAL TABLE docs
USING fts5(title, body);
CREATE VIRTUAL TABLE vecs
USING vec0(embedding float[2]);
CREATE INDEX of_name ON hen (name);
CREATE VIEW names AS SELECT name FROM hen;
INSERT INTO hen VALUES (1, NULL, 'Ä''s'), (2, NULL, 'b');
INSERT INTO egg VALUES (9223372036854775806, 2);
UPDATE hen SET egg = 9223372036854775806;
INSERT INTO area (w, h) VALUES (3, 4);
INSERT INTO long VALUES (1, hex(randomblob(500000)));
INSERT INTO docs VALUES ('Moby', 'call me ishmael');
INSERT INTO vecs (rowid, embedding) VALUES (7, '[1,2]');
CREATE TRIGGER of_hen AFTER INSERT ON hen BEGIN DELETE FROM egg; END;
"#;

/// The file goes back in through the ways of an application, with their limits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_d1_database_goes_out_and_back_in() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let execute = async |database: &str, sql: &str| {
        std::fs::write(fleet.root.path().join("file.sql"), sql).unwrap();
        let arguments = ["d1", "execute", database, "--file", "file.sql"];
        let done = fleet.command("cli", &arguments).output().await.unwrap();
        let stderr = String::from_utf8_lossy(&done.stderr);
        assert!(done.status.success(), "{database}: {stderr}");
    };
    // The names of the cells are hashes, so each new cell is the next database.
    let mut known = std::collections::BTreeSet::new();
    let mut created = || {
        let keys = fleet.s3.keys("cells/__D1Database:");
        let scopes = keys
            .iter()
            .map(|key| key.split('/').nth(1).unwrap().to_owned());
        let new: Vec<_> = scopes.filter(|scope| known.insert(scope.clone())).collect();
        new.into_iter().next().expect("a new database")
    };
    let text = async |scope: &str| {
        let answer = fleet.export(&node, scope, "").await;
        assert_eq!(answer.status(), 200);
        answer.text().await.unwrap()
    };

    execute("db", DATABASE).await;
    let sql = text(&created()).await;
    assert!(
        sql.ends_with("-- complete: 6 tables, 7 rows\n"),
        "{sql:.3000}"
    );
    execute("copy", &sql).await;
    let copy = created();
    assert!(text(&copy).await == sql);
    // The import takes the file too, into a database that has nothing left.
    let empty =
        "PRAGMA foreign_keys=OFF; DROP TABLE egg; DROP TABLE hen; DROP TABLE area; DROP TABLE long;
        DROP TABLE docs; DROP TABLE vecs; DROP VIEW names; DELETE FROM sqlite_sequence";
    let end = fleet.import(&node, &copy, "id=empty", empty).await;
    assert_eq!(end.1["done"], true, "{end:?}");
    let end = fleet.import(&node, &copy, "id=back", sql.clone()).await;
    assert_eq!(end.1["done"], true, "{end:?}");
    assert!(text(&copy).await == sql);

    let exec = fleet.http.post(format!("{}/exec", node.public));
    let exec = exec.body(sql.clone()).send().await.unwrap();
    assert_eq!(exec.status(), 200, "{}", exec.text().await.unwrap());
    assert!(text(&created()).await == sql);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_export_too_many_is_refused() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let (scope, _) = fleet.visit(&node).await;
    fleet.fill(&node, MANY).await;
    let mut running = Vec::new();
    for _ in 0..4 {
        let answer = fleet.export(&node, &scope, "").await;
        assert_eq!(answer.status(), 200);
        running.push(answer);
    }
    let refused = fleet.export(&node, &scope, "").await;
    assert_eq!(refused.status(), 503);
    assert_eq!(refused.json::<Value>().await.unwrap()["state"], "not_run");
    // It needs no place to look at the cell.
    let path = format!("/data/{scope}");
    assert_eq!(fleet.get(&node, &path, Some("first")).await.0, 200);
    let one = running.pop().unwrap().text().await.unwrap();
    assert!(one.contains("-- complete"));
    assert_eq!(fleet.export(&node, &scope, "").await.status(), 200);
}

const BROKEN: &str = "throw new Error('it does not load')";
const LOOKS_OFTEN: (&str, &str) = ("CELLD_DEPLOY_POLL_S", "1");

impl Fleet {
    async fn text(&self, url: String) -> (u16, String) {
        let answer = self.http.get(url).send().await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    }

    /// Start a node with the token file that is expected to exit.
    async fn exits(&self, mut command: Command) {
        let ended = tokio::time::timeout(Duration::from_secs(60), command.output()).await;
        let ended = ended.expect("the node runs").unwrap();
        let stderr = String::from_utf8_lossy(&ended.stderr);
        assert!(
            !ended.status.success() && stderr.contains("it does not load"),
            "{stderr}"
        );
    }
}

/// The alarm and the message come due while nobody can run them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_its_application_serves_data_only() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("node").await;
    let (scope, _) = fleet.visit(&node).await;
    assert_eq!(fleet.text(format!("{}/later", node.public)).await.0, 200);
    let due = tokio::time::Instant::now() + Duration::from_secs(8);
    let stop = fleet.http.post(format!("{}/shutdown", node.internal));
    stop.send().await.unwrap();
    node.process.wait().await.unwrap();

    fleet.deploy(BROKEN).await;
    fleet.exits(fleet.node_command("node")).await;
    let mut node = fleet.node_with("node", &[LOOKS_OFTEN]).await;
    let health = fleet
        .text(format!("{}/.well-known/celld/health", node.public))
        .await;
    assert_eq!(
        health,
        (503, r#"{"ok":false,"reason":"data_only"}"#.to_owned())
    );
    let path = format!("/data/{scope}");
    let begun = tokio::time::Instant::now();
    loop {
        let (status, answer) = fleet.get(&node, &path, Some("first")).await;
        if status == 200 {
            break;
        }
        // A node that has just started may not have its lease yet, and says so.
        assert_eq!(
            (status, &answer["state"]),
            (503, &"not_run".into()),
            "{answer}"
        );
        assert!(begun.elapsed().as_secs() < 5, "{answer}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let queues = fleet.s3.keys("cells/__Queue:");
    let queue = queues[0].split('/').nth(1).unwrap();
    let path = format!("/data/{queue}");
    assert_eq!(fleet.get(&node, &path, Some("first")).await.0, 200);

    tokio::time::sleep_until(due).await;
    assert_eq!(fleet.text(node.public.clone()).await.0, 503);
    let id = scope.strip_prefix("Room:").unwrap();
    assert_eq!(
        fleet
            .text(format!("{}/do/Room:{id}", node.internal))
            .await
            .0,
        503
    );
    let sql = fleet.export(&node, &scope, "").await.text().await.unwrap();
    assert!(
        sql.contains("INSERT INTO \"built\"") && sql.contains("-- complete"),
        "{sql}"
    );
    assert!(!sql.contains("INSERT INTO \"heard\""), "{sql}");

    fleet.deploy(WORKER).await;
    let left = tokio::time::timeout(Duration::from_secs(30), node.process.wait()).await;
    assert!(left.expect("the node stays").unwrap().success());
    let node = fleet.node("node").await;
    let begun = std::time::Instant::now();
    loop {
        let heard = fleet.text(format!("{}/heard-of", node.public)).await.1;
        if heard == "alarm,queue" {
            break;
        }
        assert!(begun.elapsed() < Duration::from_secs(30), "{heard}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_for_data_only_gives_way_to_a_healthy_one() {
    let fleet = Fleet::deployed().await;
    let healthy = fleet.node("healthy").await;
    let (scope, _) = fleet.visit(&healthy).await;
    fleet.deploy(BROKEN).await;
    let mut other = fleet.node_command("other");
    other.env("CELLD_DATA_TOKEN_FILE", fleet.root.path().join("token"));
    fleet.exits(other).await;
    assert_eq!(fleet.visit(&healthy).await.0, scope);

    let bucket = fleet.s3.open();
    let lease = async |name: &str| -> Value {
        let lease = bucket.get(&format!("nodes/{name}.json")).await.unwrap();
        serde_json::from_slice(&lease.unwrap().0).unwrap()
    };
    let mut lives = lease("healthy").await;
    drop(healthy);
    // Its lease has to end.
    tokio::time::sleep(Duration::from_secs(11)).await;
    let mut other = fleet.node_with("other", &[LOOKS_OFTEN]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(lease("other").await["load"]["draining"], true);
    assert!(other.process.try_wait().unwrap().is_none());

    lives["expires_ms"] = json!(u64::MAX / 2);
    let lives = serde_json::to_vec(&lives).unwrap();
    bucket.put("nodes/healthy.json", lives).await.unwrap();
    let left = tokio::time::timeout(Duration::from_secs(30), other.process.wait()).await;
    left.expect("the node stays").unwrap();
}

/// The reason passes, and nobody deploys.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_for_data_only_tries_its_deployment_again() {
    let fleet = Fleet::deployed().await;
    // The deployment keeps its name, and only its files change for a while.
    let bucket = fleet.s3.open();
    let files = fleet.s3.keys("deploy/data/");
    let mut good = Vec::new();
    for key in files.iter().filter(|key| !key.ends_with("current.json")) {
        good.push((key, bucket.get(key).await.unwrap().unwrap().0));
    }
    let code = files.iter().find(|key| key.ends_with(".js")).unwrap();
    let manifest = files.iter().find(|key| key.ends_with("manifest.json"));
    let (body, _) = bucket.get(manifest.unwrap()).await.unwrap().unwrap();
    let mut body: Value = serde_json::from_slice(&body).unwrap();
    body["modules"][0]["bytes"] = json!(BROKEN.len());
    let digest = <sha2::Sha256 as sha2::Digest>::digest(BROKEN);
    body["modules"][0]["sha256"] = json!(format!("{digest:x}"));
    bucket.put(code, BROKEN).await.unwrap();
    let body = serde_json::to_vec(&body).unwrap();
    bucket.put(manifest.unwrap(), body).await.unwrap();

    let mut node = fleet.node_with("node", &[LOOKS_OFTEN]).await;
    let health = format!("{}/.well-known/celld/health", node.public);
    assert!(fleet.text(health).await.1.contains("data_only"));
    for (key, body) in good {
        bucket.put(key, body).await.unwrap();
    }
    let left = tokio::time::timeout(Duration::from_secs(60), node.process.wait()).await;
    assert!(left.expect("the node stays").unwrap().success());
    let node = fleet.node("node").await;
    assert_eq!(fleet.visit(&node).await.1, 1);
}
