// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/<cell>/sql`: SQL from outside beside the application.

use std::time::Instant;

use super::*;

impl Fleet {
    /// The status and the lines of the answer.
    pub(super) async fn sql(
        &self,
        node: &Node,
        scope: &str,
        query: &str,
        body: String,
    ) -> (u16, Vec<Value>) {
        let url = format!("{}/data/{scope}/sql{query}", node.internal);
        let answer = self.http.post(url).bearer_auth("first").body(body);
        let answer = answer.send().await.unwrap();
        let status = answer.status().as_u16();
        let text = answer.text().await.unwrap_or_default();
        let lines = text.lines().map(|line| serde_json::from_str(line).unwrap());
        (status, lines.collect())
    }

    async fn room(&self, node: &Node, path: &str) -> String {
        let answer = self.http.get(format!("{}{path}", node.public)).send().await;
        let answer = answer.unwrap();
        let (status, text) = (answer.status(), answer.text().await.unwrap());
        assert_eq!(status, 200, "{path}: {text}");
        text
    }
}

fn lines(statements: &[&str]) -> String {
    let lines = statements
        .iter()
        .map(|sql| json!({ "sql": sql }).to_string());
    lines.collect::<Vec<_>>().join("\n")
}

/// All of it or nothing, through each of the two nodes. The application sees it, and a
/// read is refused what writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_reads_and_writes_the_database_of_an_object() {
    let fleet = Fleet::deployed().await;
    let owner = fleet.node("a").await;
    let other = fleet.node("b").await;
    let (scope, _) = fleet.visit(&owner).await;
    for (node, last) in [(&owner, 3), (&other, 5)] {
        let write = lines(&[
            "INSERT INTO built VALUES (7)",
            "INSERT INTO built VALUES (8) RETURNING x",
        ]);
        let (status, answer) = fleet.sql(node, &scope, "?write=1", write).await;
        assert_eq!(status, 200);
        assert_eq!(
            answer[4..],
            [
                json!({"changes": 1, "rowsRead": 1, "rowsWritten": 1, "lastRowId": last}),
                json!({"done": true, "rows": 1, "statements": 2})
            ],
            "{answer:?}"
        );
        let half = lines(&["DELETE FROM built", "INSERT INTO missing VALUES (1)"]);
        let (_, answer) = fleet.sql(node, &scope, "?write=1", half).await;
        assert_eq!(answer.len(), 1);
        assert_eq!(
            (&answer[0]["errorIndex"], &answer[0]["state"]),
            (&json!(1), &json!("failed"))
        );
        let (_, answer) = fleet
            .sql(node, &scope, "", lines(&["DELETE FROM built"]))
            .await;
        assert_eq!(answer.last().unwrap()["state"], "failed", "{answer:?}");
    }
    assert!(fleet.room(&owner, "/").await.ends_with(" 5"));
    let read = lines(&["SELECT sum(x) AS s, count(*) AS n FROM built"]);
    let (_, answer) = fleet.sql(&other, &scope, "", read.clone()).await;
    assert_eq!(
        answer[..2],
        [json!({"columns": ["s", "n"]}), json!([31, 5])]
    );
    let (_, answer) = fleet.sql(&other, &scope, "?summary=1", read).await;
    assert_eq!(answer.len(), 2, "{answer:?}");

    // The names of celld itself, and an object that is not there.
    let reserved = lines(&["DELETE FROM _cf_KV"]);
    let (_, answer) = fleet.sql(&owner, &scope, "?write=1", reserved).await;
    assert_eq!(answer[0]["state"], "failed", "{answer:?}");
    let before = fleet.s3.keys("");
    let missing = scope.replace(':', ":0");
    let (status, _) = fleet
        .sql(
            &owner,
            &missing[..scope.len()],
            "?write=1",
            lines(&["SELECT 1"]),
        )
        .await;
    assert_eq!(status, 404);
    let made = |keys: Vec<String>| {
        keys.into_iter()
            .filter(|key| key.contains(&missing[..scope.len()]))
            .count()
    };
    assert_eq!((made(before), made(fleet.s3.keys(""))), (0, 0));
}

/// `blockConcurrencyWhile` ends first, and the write is not in the middle of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_waits_for_a_critical_section() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let (scope, _) = fleet.visit(&node).await;
    let blocked = fleet.room(&node, "/block?ms=1500");
    let write = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let begun = Instant::now();
        let sql = lines(&["INSERT INTO built VALUES (9)"]);
        let (_, answer) = fleet.sql(&node, &scope, "?write=1", sql).await;
        assert_eq!(answer.last().unwrap()["done"], true, "{answer:?}");
        begun.elapsed()
    };
    let (blocked, waited) = tokio::join!(blocked, write);
    assert_eq!(blocked, "1 1");
    assert!(waited >= Duration::from_millis(800), "{waited:?}");
    assert!(fleet.room(&node, "/").await.ends_with(" 2"));
}

/// The time of a write counts while the object is at work, too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_does_not_wait_longer_than_its_caller_allows() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let (scope, _) = fleet.visit(&node).await;
    let blocked = fleet.room(&node, "/block?ms=4000");
    let write = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let begun = Instant::now();
        let sql = lines(&["INSERT INTO built VALUES (9)"]);
        let query = "?write=1&timeout_ms=500";
        let (_, answer) = fleet.sql(&node, &scope, query, sql).await;
        let last = answer.last().unwrap();
        assert_eq!(last["state"], "failed", "{answer:?}");
        assert!(last["error"].as_str().unwrap().contains("timeout_ms"));
        begun.elapsed()
    };
    let (_, waited) = tokio::join!(blocked, write);
    assert!(waited < Duration::from_secs(2), "{waited:?}");
    assert!(fleet.room(&node, "/").await.ends_with(" 1"));
    // A statement that runs for too long names the same limit.
    let numbers =
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n";
    let query = "?write=1&timeout_ms=500";
    let (_, answer) = fleet.sql(&node, &scope, query, lines(&[numbers])).await;
    let error = answer.last().unwrap()["error"].as_str().unwrap();
    assert!(error.contains("timeout_ms"), "{error}");
}

/// A caller that sends a byte now and then keeps neither a place nor a snapshot. All the
/// places of the node are taken this way, and are free again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_drips_has_an_end() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DATA_READ_TIMEOUT_S", "2")];
    let node = fleet.node_with("a", &env).await;
    let (scope, _) = fleet.visit(&node).await;
    for query in ["", "?write=1"] {
        let begun = Instant::now();
        let drips = (0..4).map(|_| {
            let drops = futures_util::stream::unfold((), |()| async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                Some((Ok::<_, std::io::Error>("\n"), ()))
            });
            let url = format!("{}/data/{scope}/sql{query}", node.internal);
            let request = fleet.http.post(url).bearer_auth("first");
            let request = request.body(reqwest::Body::wrap_stream(drops)).send();
            async {
                // The caller hears of it before it has ended its request.
                let mut answer = request.await.unwrap();
                let line = answer.chunk().await.unwrap().unwrap();
                serde_json::from_slice::<Value>(&line).unwrap()
            }
        });
        let ends = futures_util::future::join_all(drips);
        let ends = tokio::time::timeout(Duration::from_secs(10), ends).await;
        for end in ends.expect("the requests have no end") {
            assert_ne!(end["done"], true, "{query}: {end}");
            let error = end["error"].as_str().unwrap();
            assert!(error.contains("CELLD_DATA_READ_TIMEOUT_S"), "{error}");
        }
        assert!(begun.elapsed() >= Duration::from_secs(2));
        let (status, answer) = fleet.sql(&node, &scope, "", lines(&["SELECT 1"])).await;
        assert_eq!((status, &answer[1]), (200, &json!([1])), "{answer:?}");
    }
}

/// A slow caller that reads much does not hold the object up, and sees one state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_read_does_not_hold_the_object() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let (scope, _) = fleet.visit(&node).await;
    fleet.room(&node, "/fill?rows=20000").await;
    let url = format!("{}/data/{scope}/sql", node.internal);
    let body = lines(&["SELECT body, (SELECT count(*) FROM built) FROM big"]);
    let answer = fleet.http.post(url).bearer_auth("first").body(body);
    let mut answer = answer.send().await.unwrap();
    let mut text = answer.chunk().await.unwrap().unwrap().to_vec();
    let mut longest = Duration::ZERO;
    for n in 0..60 {
        let begun = Instant::now();
        let write = lines(&[&format!("INSERT INTO built VALUES ({n})")]);
        if n % 20 == 0 {
            // A write from outside goes beside a read from outside.
            let (_, wrote) = fleet.sql(&node, &scope, "?write=1", write).await;
            assert_eq!(wrote.last().unwrap()["done"], true, "{wrote:?}");
        } else {
            fleet.room(&node, "/").await;
        }
        longest = longest.max(begun.elapsed());
        tokio::time::sleep(Duration::from_millis(50)).await;
        text.extend(answer.chunk().await.unwrap().unwrap_or_default());
    }
    assert!(longest < Duration::from_secs(1), "{longest:?}");
    while let Some(chunk) = answer.chunk().await.unwrap() {
        text.extend(chunk);
    }
    let text = String::from_utf8(text).unwrap();
    let mut rows = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    assert_eq!(rows.next().unwrap()["columns"][0], "body");
    let rows: Vec<_> = rows.collect();
    assert_eq!(rows.last().unwrap()["rows"], 20000);
    assert!(rows[..20000].iter().all(|row| row[1] == 1));
}

/// The caller hears nothing or "unknown" when the node dies in a write, and never that
/// nothing has run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_dies_in_a_write_does_not_say_that_nothing_ran() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let mut node = fleet.node_with("a", &env).await;
    let (scope, _) = fleet.visit(&node).await;
    let url = format!("{}/data/{scope}/sql?write=1", node.internal);
    let slow = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30000000) INSERT INTO built SELECT i FROM n WHERE i % 3000 = 0";
    let write = fleet
        .http
        .post(url)
        .bearer_auth("first")
        .body(lines(&[slow]));
    let write = tokio::spawn(write.send());
    tokio::time::sleep(Duration::from_millis(500)).await;
    node.process.kill().await.unwrap();
    if let Ok(answer) = write.await.unwrap() {
        let text = answer.text().await.unwrap_or_default();
        assert!(
            !text.contains("not_run") && !text.contains("failed"),
            "{text}"
        );
    }
    let node = fleet.node_with("a", &env).await;
    let begun = Instant::now();
    let read = loop {
        let count = lines(&["SELECT count(*) FROM built"]);
        let (status, answer) = fleet.sql(&node, &scope, "", count).await;
        if status == 200 {
            break answer;
        }
        assert!(begun.elapsed().as_secs() < 40, "{answer:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // The transaction was cut off as a whole.
    assert_eq!(read[1], json!([1]));
}

/// A statement that has no end does not hold up a node that stops, and nothing of it stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_stops_ends_a_statement_that_runs() {
    let fleet = Fleet::deployed().await;
    // The handlers have five eighths of this.
    let env = [("CELLD_SHUTDOWN_TOTAL_MS", "16000")];
    let mut node = fleet.node_with("a", &env).await;
    let (scope, _) = fleet.visit(&node).await;
    let numbers = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n)";
    let write = format!("{numbers} INSERT INTO built SELECT i FROM n WHERE i % 3000 = 0");
    let read = format!("{numbers} SELECT count(*) FROM n");
    let ask = |query: &str, sql: &str| {
        let url = format!("{}/data/{scope}/sql{query}", node.internal);
        let request = fleet
            .http
            .post(url)
            .bearer_auth("first")
            .body(lines(&[sql]));
        tokio::spawn(async move { request.send().await?.text().await })
    };
    let asked = [ask("?write=1", &write), ask("", &read)];
    tokio::time::sleep(Duration::from_millis(500)).await;
    let pid = node.process.id().unwrap().to_string();
    let begun = Instant::now();
    let sent = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status();
    assert!(sent.unwrap().success());
    let ended = tokio::time::timeout(Duration::from_secs(14), node.process.wait()).await;
    assert!(ended.expect("it does not stop").unwrap().success());
    eprintln!("the node stopped after {:?}", begun.elapsed());
    for answer in asked {
        if let Ok(text) = answer.await.unwrap() {
            assert!(!text.contains("\"done\":true"), "{text}");
        }
    }
    let node = fleet.node("a").await;
    let count = lines(&["SELECT count(*) FROM built"]);
    let (status, answer) = fleet.sql(&node, &scope, "", count).await;
    assert_eq!((status, &answer[1]), (200, &json!([1])), "{answer:?}");
}

/// The next version has no such class. Its data can still be read and changed, and it is
/// all there when the class comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_data_of_a_class_that_was_removed_is_there() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let (scope, _) = fleet.visit(&node).await;
    drop(node);
    let without = json!({
        "name": "data", "main": "index.js", "no_bundle": true, "compatibility_date": "2026-01-01",
        "migrations": [
            {"tag": "v1", "new_sqlite_classes": ["Room"]}
        ]
    });
    let root = fleet.root.path();
    std::fs::write(root.join("wrangler.json"), without.to_string()).unwrap();
    let worker = "export default { fetch: () => new Response('no rooms') };";
    std::fs::write(root.join("index.js"), worker).unwrap();
    let deployed = fleet
        .command("cli", &["deploy", "."])
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&deployed.stderr);
    assert!(deployed.status.success(), "{stderr}");
    let node = fleet.node_with("b", &[LOOKS_OFTEN]).await;
    assert_eq!(fleet.room(&node, "/").await, "no rooms");
    let write = lines(&[
        "INSERT INTO built VALUES (5)",
        "SELECT x FROM built ORDER BY x",
    ]);
    let (status, answer) = fleet.sql(&node, &scope, "?write=1", write).await;
    assert_eq!(status, 200, "{answer:?}");
    assert_eq!(answer[3..5], [json!([1]), json!([5])], "{answer:?}");

    // The class comes back to the same node, which has the cell open.
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    fleet.deploy(WORKER).await;
    let begun = Instant::now();
    let text = loop {
        let text = fleet.room(&node, "/").await;
        if text != "no rooms" {
            break text;
        }
        assert!(begun.elapsed().as_secs() < 40);
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // Both rows, and the one that its constructor adds.
    assert_eq!(text, format!("{scope} 3"));
}

/// celld keeps no copy of a value beside the database. The object has its own variables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_read_of_the_application_sees_a_write_from_outside() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let (scope, _) = fleet.visit(&node).await;
    for (word, seen) in [("old", "old,old,old"), ("new", "new,new,old")] {
        let put = json!({"kv": "put", "key": "word", "value": word}).to_string();
        let (_, answer) = fleet.sql(&node, &scope, "?write=1", put).await;
        assert_eq!(answer.last().unwrap()["done"], true, "{answer:?}");
        assert_eq!(fleet.room(&node, "/word").await, seen);
    }
    assert_eq!(fleet.evict(&node, &scope).await, 200);
    assert_eq!(fleet.room(&node, "/word").await, "new,new,new");
}

/// What the application keeps comes out as JSON, and V8 reads what JSON made as the same
/// values. The bytes go out and back unchanged, with a table in the same transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_kv_of_an_object_goes_out_and_back() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let (scope, _) = fleet.visit(&node).await;
    fleet.room(&node, "/keep").await;
    let list = |raw: bool| json!({"kv": "list", "raw": raw}).to_string();
    for raw in [false, true] {
        let before = fleet.room(&node, "/kept").await;
        let (_, listed) = fleet.sql(&node, &scope, "", list(raw)).await;
        assert_eq!(listed.last().unwrap()["rows"], 15, "{listed:?}");
        if !raw {
            let of =
                |key: &str| listed.iter().find(|line| line["key"] == key).unwrap()["value"].clone();
            assert_eq!(of("date"), json!({"$": "date", "v": 5}));
            assert_eq!(
                of("big"),
                json!({"$": "bigint", "v": "-1180591620717411303424"})
            );
            assert_eq!(
                of("me"),
                json!({"$": "object", "id": 0, "v": {"name": "me", "me": {"$": "ref", "id": 0}}})
            );
            assert!(
                listed.iter().all(|line| line["error"].is_null()),
                "{listed:?}"
            );
        }
        let mut body = vec![
            json!({"kv": "clear"}),
            json!({"sql": "INSERT INTO built VALUES (3)"}),
        ];
        for line in listed.iter().filter(|line| !line["key"].is_null()) {
            let what = if raw { "base64" } else { "value" };
            body.push(json!({"kv": "put", "key": line["key"], what: line[what]}));
        }
        body.push(json!({"kv": "put", "key": "gone", "value": 1}));
        body.push(json!({"kv": "delete", "key": "gone"}));
        let body: Vec<_> = body.iter().map(Value::to_string).collect();
        let (_, answer) = fleet.sql(&node, &scope, "?write=1", body.join("\n")).await;
        assert_eq!(answer.last().unwrap()["done"], true, "{answer:?}");
        let now = fleet.room(&node, "/kept").await;
        let (kept, now): (Vec<String>, Vec<String>) = (
            serde_json::from_str(&before).unwrap(),
            serde_json::from_str(&now).unwrap(),
        );
        for (before, after) in kept.iter().zip(&now) {
            // JSON has no hole in an array, and shows null there.
            if raw || !before.starts_with("list=") {
                assert_eq!(before, after);
            }
        }
        assert_eq!(kept.len(), now.len());
    }
}
