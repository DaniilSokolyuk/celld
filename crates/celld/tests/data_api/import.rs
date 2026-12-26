// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/<cell>/import` on real nodes, with an application that uses the database.

use std::time::Instant;

use super::*;

const CLOSED: &str = "Currently processing a long-running import.";

type File = tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>;

impl Fleet {
    fn import_url(&self, node: &Node, cell: &str, query: &str) -> String {
        format!("{}/data/{cell}/import?{query}", node.internal)
    }

    /// Send a file, and give the status and the last line of the answer.
    pub(super) async fn import(
        &self,
        node: &Node,
        cell: &str,
        query: &str,
        body: impl Into<reqwest::Body>,
    ) -> (u16, Value) {
        let request = self.http.post(self.import_url(node, cell, query));
        let answer = request.bearer_auth("first").body(body).send().await;
        last_line(answer.unwrap()).await
    }

    /// Begin an import whose file comes piece by piece.
    pub(super) async fn slowly(
        &self,
        node: &Node,
        cell: &str,
        id: &str,
    ) -> (File, tokio::task::JoinHandle<(u16, Value)>) {
        let (file, mut pieces) = tokio::sync::mpsc::channel(1);
        let pieces = futures_util::stream::poll_fn(move |context| pieces.poll_recv(context));
        let url = self.import_url(node, cell, &format!("id={id}"));
        let request = self.http.post(url).bearer_auth("first");
        let request = request.body(reqwest::Body::wrap_stream(pieces));
        let end = tokio::spawn(async move { last_line(request.send().await.unwrap()).await });
        (file, end)
    }

    async fn asks(&self, node: &Node, cell: &str, id: &str) -> Value {
        let path = format!("/data/{cell}/import?id={id}");
        self.get(node, &path, Some("first")).await.1
    }

    async fn exec(&self, node: &Node, sql: &str) -> (u16, String) {
        let request = self.http.post(format!("{}/exec", node.public));
        let answer = request.body(sql.to_owned()).send().await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    }

    /// The rows that the application sees, or its error.
    async fn rows(&self, node: &Node) -> Result<Vec<i64>, String> {
        let url = format!("{}/rows", node.public);
        let answer = self.http.get(url).send().await.unwrap();
        let (status, text) = (answer.status(), answer.text().await.unwrap());
        let rows: Vec<Value> = match status.is_success() {
            true => serde_json::from_str(&text).unwrap(),
            false => return Err(text),
        };
        Ok(rows.iter().map(|row| row["x"].as_i64().unwrap()).collect())
    }

    /// The same, once the application gets an answer.
    async fn rows_soon(&self, node: &Node) -> Vec<i64> {
        let begun = Instant::now();
        loop {
            match self.rows(node).await {
                Ok(rows) => return rows,
                Err(error) => assert!(begun.elapsed().as_secs() < 30, "{error}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The database of the application, with one row.
    pub(super) async fn database(&self, node: &Node) -> String {
        let made = "CREATE TABLE kept (x INTEGER); INSERT INTO kept VALUES (1)";
        let (status, text) = self.exec(node, made).await;
        assert_eq!(status, 200, "{text}");
        let keys = self.s3.keys("cells/__D1Database:");
        keys[0].split('/').nth(1).unwrap().to_owned()
    }

    async fn until_running(&self, node: &Node, cell: &str, id: &str) {
        let begun = Instant::now();
        while self.asks(node, cell, id).await["state"] != "running" {
            assert!(begun.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

async fn last_line(answer: reqwest::Response) -> (u16, Value) {
    let status = answer.status().as_u16();
    // A node that is killed cuts its answer off.
    let text = answer.text().await.unwrap_or_default();
    let line = text.lines().last().unwrap_or("null");
    (status, serde_json::from_str(line).unwrap_or(Value::Null))
}

/// Nobody has the outcome of this import. `Some(false)` when nothing of it is there.
fn is_unknown(answer: &Value) -> Option<bool> {
    assert_eq!(answer["state"], "unknown", "{answer}");
    answer["in_database"].as_bool()
}

fn piece(sql: &str) -> Result<Vec<u8>, std::io::Error> {
    Ok(sql.as_bytes().to_vec())
}

/// Asked at a node that does not own the database, which stays closed until the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_database_is_closed_until_all_of_the_file_is_there() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let cell = fleet.database(&owner).await;
    let other = fleet.node("other").await;
    let nothing = fleet.asks(&other, &cell, "a").await;
    assert_eq!(is_unknown(&nothing), Some(false), "{nothing}");

    let (file, end) = fleet.slowly(&other, &cell, "a").await;
    file.send(piece("INSERT INTO kept VALUES (2);\nINSERT INTO kept"))
        .await
        .unwrap();
    fleet.until_running(&other, &cell, "a").await;
    for node in [&owner, &other] {
        let (status, text) = fleet.exec(node, "INSERT INTO kept VALUES (9)").await;
        assert!(status == 409 && text.contains(CLOSED), "{text}");
        assert!(fleet.rows(node).await.is_err());
    }
    let export = fleet.export(&other, &cell, "").await;
    assert_eq!(export.status(), 409);
    let export: Value = export.json().await.unwrap();
    assert!(
        export["error"].as_str().unwrap().contains(CLOSED),
        "{export}"
    );
    assert_eq!(export["state"], "not_run");
    // Another import waits its turn, and other objects go on.
    let (status, second) = fleet.import(&owner, &cell, "id=b", "SELECT 1").await;
    assert_eq!((status, &second["state"]), (409, &json!("not_run")));
    fleet.visit(&owner).await;

    file.send(piece(" VALUES (3)")).await.unwrap();
    drop(file);
    let (status, end) = end.await.unwrap();
    assert_eq!((status, &end["done"]), (200, &json!(true)), "{end}");
    assert_eq!(
        (&end["statements"], &end["changes"]),
        (&json!(2), &json!(2))
    );
    assert_eq!(fleet.rows(&owner).await.unwrap(), [1, 2, 3]);
    assert_eq!(fleet.asks(&other, &cell, "a").await, end);
    // The caller lost the answer and sends the file again.
    let again = fleet
        .import(&other, &cell, "id=a", "INSERT INTO kept VALUES (4)")
        .await;
    assert_eq!(again, (200, end));
    assert_eq!(fleet.rows(&owner).await.unwrap(), [1, 2, 3]);
    assert_eq!(
        fleet.exec(&owner, "INSERT INTO kept VALUES (5)").await.0,
        200
    );
}

/// The application writes without a pause while a file fails at its last statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_that_fails_costs_the_application_no_write() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let cell = fleet.database(&node).await;
    let file = "INSERT INTO kept VALUES (-1);\n".repeat(20_000) + "INSERT INTO nowhere VALUES (1);";
    let writes = async {
        let (mut kept, mut refused) = (vec![1], 0);
        for n in 2.. {
            let (status, text) = fleet
                .exec(&node, &format!("INSERT INTO kept VALUES ({n})"))
                .await;
            match status {
                200 => kept.push(n),
                _ => {
                    assert!(text.contains(CLOSED), "{text}");
                    refused += 1;
                }
            }
            // It also writes after the import.
            if refused > 0 && status == 200 && kept.last() == Some(&n) && kept.len() > 5 {
                break;
            }
        }
        (kept, refused)
    };
    let import = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        fleet.import(&node, &cell, "id=a", file).await
    };
    let ((kept, refused), (_, end)) = tokio::join!(writes, import);
    assert_eq!(
        (&end["state"], &end["statement"]),
        (&json!("failed"), &json!(20_001)),
        "{end}"
    );
    assert!(refused > 0);
    assert_eq!(fleet.rows(&node).await.unwrap(), kept);
    let known = fleet.asks(&node, &cell, "a").await;
    assert_eq!(
        (&known["state"], &known["error"]),
        (&json!("failed"), &end["error"])
    );
}

/// The node dies in the middle, once with another one beside it and once alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_stays_of_an_import_whose_node_was_killed() {
    for pair in [true, false] {
        let fleet = Fleet::deployed().await;
        let lease = [("CELLD_TTL_MS", "3000")];
        let mut owner = fleet.node_with("owner", &lease).await;
        let cell = fleet.database(&owner).await;
        let other = match pair {
            true => Some(fleet.node_with("other", &lease).await),
            false => None,
        };
        let (file, end) = fleet.slowly(&owner, &cell, "a").await;
        let rows = "INSERT INTO kept VALUES (-1);\n".repeat(20_000);
        file.send(piece(&rows)).await.unwrap();
        fleet.until_running(&owner, &cell, "a").await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        owner.process.kill().await.unwrap();
        assert_eq!(end.await.unwrap().1["done"], Value::Null);
        let next = match other {
            Some(other) => other,
            // The same disk, which has the WAL of the import.
            None => fleet.node_with("owner", &lease).await,
        };
        let begun = Instant::now();
        while fleet.rows(&next).await != Ok(vec![1]) {
            assert!(begun.elapsed() < Duration::from_secs(40), "pair: {pair}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let nothing = fleet.asks(&next, &cell, "a").await;
        assert_eq!(is_unknown(&nothing), Some(false), "{nothing}");
        assert_eq!(
            fleet.exec(&next, "INSERT INTO kept VALUES (2)").await.0,
            200
        );
    }
}

/// The caller goes away, or sends nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_that_does_not_come_to_its_end_opens_the_database_again() {
    let fleet = Fleet::deployed().await;
    let node = fleet
        .node_with("node", &[("CELLD_DATA_IMPORT_IDLE_S", "2")])
        .await;
    let cell = fleet.database(&node).await;
    for (id, cuts) in [("cut", true), ("idle", false)] {
        let (file, end) = fleet.slowly(&node, &cell, id).await;
        file.send(piece("INSERT INTO kept VALUES (2);"))
            .await
            .unwrap();
        fleet.until_running(&node, &cell, id).await;
        if cuts {
            let gone = std::io::Error::other("gone");
            file.send(Err(gone)).await.unwrap();
        }
        let begun = Instant::now();
        while fleet.rows(&node).await != Ok(vec![1]) {
            assert!(begun.elapsed() < Duration::from_secs(10), "{id}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let known = fleet.asks(&node, &cell, id).await;
        assert_eq!(known["state"], "failed", "{known}");
        end.abort();
    }
}

/// The rows are in the database, but only on this disk: nobody says that they stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_is_unknown_until_the_bucket_has_the_rows() {
    // A bucket that stands still for longer than a proof may is waited for.
    let (end, rows) = an_outage_after_the_commit("60", Duration::from_secs(4)).await;
    assert_eq!(end["done"], true, "{end}");
    assert_eq!(rows, [1, 2]);
}

/// Nobody waits for the bucket for ever. The rows are there when it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wait_for_the_bucket_has_an_end() {
    let (end, rows) = an_outage_after_the_commit("8", Duration::from_secs(12)).await;
    assert_eq!(end["state"], "unknown", "{end}");
    assert_eq!(rows, [1, 2]);
}

/// How an import ends whose bucket refuses for some time after the commit, and what is in
/// the database when it is back.
async fn an_outage_after_the_commit(longest: &str, outage: Duration) -> (Value, Vec<i64>) {
    let fleet = Fleet::deployed().await;
    let env = [
        ("CELLD_DURABILITY", "bucket"),
        ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "1"),
        ("CELLD_DATA_IMPORT_TIMEOUT_S", longest),
    ];
    let node = fleet.node_with("node", &env).await;
    let cell = fleet.database(&node).await;
    let (file, end) = fleet.slowly(&node, &cell, "a").await;
    file.send(piece("INSERT INTO kept VALUES (2);"))
        .await
        .unwrap();
    // It has begun, so all that was before it is in the bucket.
    let begun = Instant::now();
    while fleet.asks(&node, &cell, "a").await["statements"] != 1 {
        assert!(begun.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let of = format!("cells/{cell}/ltx");
    fleet
        .s3
        .misbehave(move |call| match call.key.starts_with(&of) {
            true => s3::Fault::Refuse,
            false => s3::Fault::None,
        });
    drop(file);
    let begun = Instant::now();
    while fleet.asks(&node, &cell, "a").await["state"] != "unknown" {
        assert!(begun.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    // The application hears it at once, and does not wait for the bucket.
    let asked = Instant::now();
    let refused = fleet.exec(&node, "SELECT 1").await;
    assert!(
        refused.0 == 409 && refused.1.contains(CLOSED),
        "{refused:?}"
    );
    assert!(asked.elapsed() < Duration::from_secs(1));
    assert_eq!(fleet.export(&node, &cell, "").await.status(), 409);
    tokio::time::sleep(outage).await;
    fleet.s3.behave();
    let (_, end) = end.await.unwrap();
    (end, fleet.rows_soon(&node).await)
}

/// A node that stops does not wait for a file that is still on its way.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_stops_gives_the_import_up() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet
        .node_with("node", &[("CELLD_SHUTDOWN_TOTAL_MS", "12000")])
        .await;
    let cell = fleet.database(&node).await;
    let (file, _end) = fleet.slowly(&node, &cell, "a").await;
    file.send(piece("INSERT INTO kept VALUES (2);"))
        .await
        .unwrap();
    fleet.until_running(&node, &cell, "a").await;
    let pid = node.process.id().unwrap().to_string();
    let stopped = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(stopped.unwrap().success());
    let exit = tokio::time::timeout(Duration::from_secs(20), node.process.wait()).await;
    assert!(exit
        .expect("the node waits for the file")
        .unwrap()
        .success());
    let next = fleet.node("next").await;
    assert_eq!(fleet.rows(&next).await.unwrap(), [1]);
    let nothing = fleet.asks(&next, &cell, "a").await;
    assert_eq!(is_unknown(&nothing), Some(false), "{nothing}");
}

/// The reader of an export is slow, and the import does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_that_runs_neither_sees_an_import_nor_holds_it() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let cell = fleet.database(&node).await;
    // More than the buffers between a node and its client hold.
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30000)
        INSERT INTO big SELECT hex(randomblob(500)) FROM n;";
    let made = format!("CREATE TABLE big (body TEXT); {rows}");
    assert_eq!(
        fleet.import(&node, &cell, "id=before", made).await.1["done"],
        true
    );
    let mut export = fleet.export(&node, &cell, "").await;
    let mut sql = export.chunk().await.unwrap().unwrap().to_vec();

    let more = format!("INSERT INTO kept VALUES (2); {rows}");
    let (_, end) = fleet.import(&node, &cell, "id=beside", more).await;
    assert_eq!(end["done"], true, "{end}");
    assert_eq!(fleet.rows(&node).await.unwrap(), [1, 2]);

    while let Some(chunk) = export.chunk().await.unwrap() {
        sql.extend(chunk);
    }
    let sql = String::from_utf8(sql).unwrap();
    assert_eq!(
        sql.lines().last(),
        Some("-- complete: 2 tables, 30001 rows")
    );
}

/// Each row that goes asks the whole table for those that refer to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_that_refers_to_itself_without_an_index_goes_back() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let cell = fleet.database(&node).await;
    let nodes = "CREATE TABLE nodes (id INTEGER PRIMARY KEY, next REFERENCES nodes(id));
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 16000)
        INSERT INTO nodes SELECT i, nullif(i - 1, 0) FROM n;";
    assert_eq!(
        fleet.import(&node, &cell, "id=nodes", nodes).await.1["done"],
        true
    );
    let before = fleet.export(&node, &cell, "").await.text().await.unwrap();
    for (id, begin) in [
        ("plain", ""),
        ("defer", "PRAGMA defer_foreign_keys=TRUE;"),
        ("off", "PRAGMA foreign_keys=OFF;"),
    ] {
        let file = format!(
            "{begin} DELETE FROM nodes; INSERT INTO nodes VALUES (1, NULL);
             INSERT INTO nowhere VALUES (1);"
        );
        let (_, end) = fleet.import(&node, &cell, &format!("id={id}"), file).await;
        let error = end["error"].as_str().unwrap();
        assert!(error.contains("no such table: nowhere"), "{id}: {end}");
        let after = fleet.export(&node, &cell, "").await.text().await.unwrap();
        assert!(after == before, "{id}");
    }
}

/// The log of a pair packs all objects that wait for a proof in one round. The rows of an
/// import take longer than a proof may, so they must not be packed in one. The packing takes
/// 3.6 seconds and more here. The import also writes 100 MB to the disk, and a small write
/// that waits for the same disk took up to 1.5.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_objects_of_a_pair_write_while_a_large_import_is_packed() {
    let fleet = Fleet::deployed().await;
    let env = [
        ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "3"),
        // A bundle would prove a small write too, every two seconds.
        ("CELLD_LOG_FLUSH_MS", "60000"),
    ];
    let owner = fleet.node_with("owner", &env).await;
    let cell = fleet.database(&owner).await;
    let _follower = fleet.node_with("follower", &env).await;
    fleet.fill(&owner, 1).await;
    // The pair begins to acknowledge for each other.
    tokio::time::sleep(Duration::from_secs(8)).await;

    let file = "CREATE TABLE big (body BLOB); WITH RECURSIVE n(i) AS
        (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
        INSERT INTO big SELECT randomblob(1000000) FROM n;";
    let import = fleet.import(&owner, &cell, "id=large", file);
    let mut import = std::pin::pin!(import);
    let mut slowest = Duration::ZERO;
    let end = loop {
        let begun = Instant::now();
        // It fails unless the answer is 200.
        let write = async {
            fleet.fill(&owner, 1).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        celld::asyncrt::select! {
            end = &mut import => break end,
            () = write => slowest = slowest.max(begun.elapsed()),
        }
    };
    assert_eq!(end.1["done"], true, "{end:?}");
    assert!(slowest < Duration::from_secs(3), "{slowest:?}");
}

/// A new deployment does not wait for a file that is still on its way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_deployment_gives_the_import_up() {
    let fleet = Fleet::deployed().await;
    let age = [("CELLD_DEPLOY_MAX_AGE_S", "2")];
    let node = fleet.node_with("node", &age).await;
    let cell = fleet.database(&node).await;
    let (file, _end) = fleet.slowly(&node, &cell, "a").await;
    file.send(piece("INSERT INTO kept VALUES (2);"))
        .await
        .unwrap();
    fleet.until_running(&node, &cell, "a").await;
    let worker = format!("{WORKER}\n// The next version.");
    std::fs::write(fleet.root.path().join("index.js"), worker).unwrap();
    let deployed = fleet.command("cli", &["deploy", "."]).output().await;
    assert!(deployed.unwrap().status.success());
    assert_eq!(fleet.reload(&node).await, 200);
    let begun = Instant::now();
    while fleet.rows(&node).await != Ok(vec![1]) {
        assert!(begun.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(fleet.asks(&node, &cell, "a").await["state"], "failed");
    assert_eq!(
        fleet.exec(&node, "INSERT INTO kept VALUES (3)").await.0,
        200
    );
}

/// Only a database takes a file, by name and only when it is asked to be made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_goes_only_where_it_was_meant_to() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let (room, _) = fleet.visit(&node).await;
    let refused = async |cell: &str, query: &str, status: u16| {
        let (got, end) = fleet.import(&node, cell, query, "SELECT 1").await;
        assert_eq!(
            (got, &end["state"]),
            (status, &json!("not_run")),
            "{query}: {end}"
        );
    };
    refused(&room, "id=a", 400).await;
    // The route to an object that does not exist would create it.
    let nobody = format!("{}:{}", room.split(':').next().unwrap(), "b".repeat(64));
    refused(&nobody, "id=a&create=1", 400).await;
    assert!(fleet.s3.keys("").iter().all(|key| !key.contains(&nobody)));
    let cell = fleet.database(&node).await;
    for query in ["", "id=", "id=a%20b", "id=a&other=1"] {
        refused(&cell, query, 400).await;
    }
    let new = format!("__D1Database:{}", "a".repeat(64));
    refused(&new, "id=a", 404).await;
    assert_eq!(fleet.s3.keys(&format!("cells/{new}")), [""; 0]);
    let file = "CREATE TABLE t (x); INSERT INTO t VALUES (1)";
    let (_, end) = fleet.import(&node, &new, "id=a&create=1", file).await;
    assert_eq!(end["done"], true, "{end}");
    let sql = fleet.export(&node, &new, "").await.text().await.unwrap();
    assert!(
        sql.contains("INSERT INTO \"t\"") || sql.contains("INSERT INTO t"),
        "{sql}"
    );
}

/// The answer is there long before the end of a large file, and its caller gets it, also
/// through a node that does not own the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_before_the_end_of_the_file_arrives() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("owner").await;
    let cell = fleet.database(&owner).await;
    let other = fleet.node("other").await;
    let rest = format!("-- {}\n", "x".repeat(1000)).repeat(30_000);
    let file = format!("INSERT INTO kept VALUES (2);\n{rest}");
    let (_, first) = fleet.import(&owner, &cell, "id=a", file.clone()).await;
    assert_eq!(first["done"], true, "{first}");
    let wrong = format!("INSERT INTO nowhere VALUES (1);\n{rest}");
    for turn in 0..3 {
        for node in [&owner, &other] {
            let (status, again) = fleet.import(node, &cell, "id=a", file.clone()).await;
            assert_eq!((status, &again), (200, &first), "{turn}");
            let id = format!("id=wrong{turn}");
            let (_, failed) = fleet.import(node, &cell, &id, wrong.clone()).await;
            assert_eq!(
                (&failed["state"], &failed["statement"]),
                (&json!("failed"), &json!(1)),
                "{turn}: {failed}"
            );
            let (status, refused) = fleet.import(node, &cell, "id=", file.clone()).await;
            assert_eq!((status, &refused["state"]), (400, &json!("not_run")));
        }
        // Nobody with this token gets further than the first line of the request.
        let request = fleet.http.post(fleet.import_url(&owner, &cell, "id=b"));
        let request = request.bearer_auth("wrong").body(file.clone());
        assert_eq!(request.send().await.unwrap().status(), 401);
    }
    assert_eq!(fleet.rows(&owner).await, Ok(vec![1, 2]));
}

/// A file can end before its first statement does, or have none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_ends_where_it_ends() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let cell = fleet.database(&node).await;
    let files = [
        ("empty", "", 0),
        ("comment", "-- nothing to do\n", 0),
        ("open", "INSERT INTO kept VALUES (2)", 1),
        ("pragma", "PRAGMA foreign_keys=OFF", 1),
        ("closed", "INSERT INTO kept VALUES (3);", 1),
    ];
    for (id, file, statements) in files {
        let query = format!("id={id}");
        let import = fleet.import(&node, &cell, &query, file);
        let end = tokio::time::timeout(Duration::from_secs(30), import).await;
        let (_, end) = end.unwrap_or_else(|_| panic!("{id} has no end"));
        assert_eq!(end["done"], true, "{id}: {end}");
        assert_eq!(end["statements"], statements, "{id}: {end}");
    }
}

/// An import that the database no longer remembers is done all the same, so nobody says
/// that it failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_of_long_ago_has_not_failed() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("node").await;
    let cell = fleet.database(&node).await;
    for n in 0..17 {
        let sql = format!("INSERT INTO kept VALUES ({})", n + 2);
        let (_, end) = fleet.import(&node, &cell, &format!("id={n}"), sql).await;
        assert_eq!(end["done"], true, "{end}");
    }
    assert_eq!(fleet.asks(&node, &cell, "1").await["done"], true);
    let first = fleet.asks(&node, &cell, "0").await;
    assert_eq!(is_unknown(&first), None, "{first}");
    let error = first["error"].as_str().unwrap();
    assert!(error.contains("last 16 imports"), "{error}");
}
