// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/<cell>/restore`: a database goes back to a point while the application writes.

use std::time::Instant;

use super::*;

impl Fleet {
    pub(super) async fn exec_ok(&self, node: &Node, sql: &str) {
        let url = format!("{}/exec", node.public);
        let answer = self.http.post(url).body(sql.to_owned()).send().await;
        let answer = answer.unwrap();
        let (status, text) = (answer.status(), answer.text().await.unwrap());
        assert_eq!(status, 200, "{sql}: {text}");
    }

    pub(super) async fn numbers(&self, node: &Node) -> Vec<i64> {
        let answer = self.http.get(format!("{}/rows", node.public)).send().await;
        let rows: Vec<Value> = answer.unwrap().json().await.unwrap();
        rows.iter().map(|row| row["x"].as_i64().unwrap()).collect()
    }

    /// The database of the application, and its scope.
    pub(super) async fn numbered(&self, node: &Node) -> String {
        self.exec_ok(node, "CREATE TABLE kept (x INTEGER PRIMARY KEY)")
            .await;
        let keys = self.s3.keys("cells/__D1Database:");
        keys[0].split('/').nth(1).unwrap().to_owned()
    }

    /// The last point that `celld cell history` finds, without a node.
    pub(super) async fn point(&self, scope: &str) -> String {
        let found = self.cli(&["cell", "history", scope, "--json"]).await;
        found["point"]["bookmark"].as_str().unwrap().to_owned()
    }

    /// The same from the names of the objects, for a test that is in a hurry: it starts no
    /// program. Every write is in the bucket as an object of the lowest level.
    fn point_now(&self, scope: &str) -> String {
        let last = |key: &String| {
            let (epoch, file) = key.split_once("/ltx/e")?.1.split_once("/0000/")?;
            let last = file.strip_suffix(".ltx")?.split_once('-')?.1;
            Some((epoch.parse::<u64>().ok()?, last.to_owned()))
        };
        let keys = self.s3.keys(&format!("cells/{scope}/ltx/"));
        let (epoch, last) = keys.iter().filter_map(last).max().expect("no object");
        format!("{epoch:016x}-{last}")
    }

    /// What a command prints, one line of JSON at most.
    pub(super) async fn cli(&self, arguments: &[&str]) -> Value {
        let done = self.command("cli", arguments).output().await.unwrap();
        let stderr = String::from_utf8_lossy(&done.stderr);
        assert!(done.status.success(), "{stderr}");
        serde_json::from_slice(&done.stdout).unwrap_or(Value::Null)
    }

    /// The status and the last line of a restore, by a caller that has just looked.
    pub(super) async fn restore(
        &self,
        node: &Node,
        scope: &str,
        id: &str,
        to: &str,
    ) -> (u16, Value) {
        let seen = self.point(scope).await;
        self.restore_seen(node, scope, id, to, &seen).await
    }

    pub(super) async fn restore_seen(
        &self,
        node: &Node,
        scope: &str,
        id: &str,
        to: &str,
        seen: &str,
    ) -> (u16, Value) {
        let query = format!("id={id}&bookmark={to}&seen={seen}");
        let url = format!("{}/data/{scope}/restore?{query}", node.internal);
        let answer = self.http.post(url).bearer_auth("first").send().await;
        let answer = answer.unwrap();
        let status = answer.status().as_u16();
        let text = answer.text().await.unwrap_or_default();
        let line = text.lines().last().unwrap_or("null");
        (status, serde_json::from_str(line).unwrap_or(Value::Null))
    }

    async fn ended(&self, node: &Node, scope: &str, id: &str) -> Value {
        let path = format!("/data/{scope}/restore?id={id}");
        let (status, end) = self.get(node, &path, Some("first")).await;
        assert_eq!(status, 200, "{end}");
        end
    }

    /// The answer once the restore writes its snapshot, which `misbehave` holds up. Gives
    /// each phase and when it was seen.
    async fn until_writing(&self, node: &Node, scope: &str, id: &str) -> Vec<(String, Duration)> {
        let begun = Instant::now();
        let mut seen: Vec<(String, Duration)> = Vec::new();
        loop {
            let asked = Instant::now();
            let now = self.ended(node, scope, id).await;
            let phase = now["phase"].to_string();
            if seen.last().is_none_or(|(last, _)| *last != phase) {
                seen.push((phase, begun.elapsed()));
            }
            assert!(asked.elapsed() < Duration::from_secs(1), "{now}");
            if now["phase"] == "writing" {
                return seen;
            }
            assert!(begun.elapsed().as_secs() < 20, "{now}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The bucket has the record of a restore, and the node waits for the answer.
    fn hold_the_record(&self) {
        self.s3.misbehave(
            |call| match !call.is_read() && call.key.ends_with("/restore.json") {
                true => s3::Fault::Hold,
                false => s3::Fault::None,
            },
        );
    }

    /// The first write of the held record is in the bucket. The phase says "building"
    /// before that.
    async fn until_recorded(&self, scope: &str) {
        let begun = Instant::now();
        while self
            .s3
            .keys(&format!("cells/{scope}/restore.json"))
            .is_empty()
        {
            assert!(begun.elapsed().as_secs() < 20, "no record");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The epoch in the record of a cell.
    pub(super) async fn epoch(&self, scope: &str) -> u64 {
        let key = format!("cells/{scope}/own.json");
        let (record, _) = self.s3.open().get(&key).await.unwrap().unwrap();
        let record: Value = serde_json::from_slice(&record).unwrap();
        record["epoch"].as_u64().unwrap()
    }
}

/// The write of a whole database, which has a level of its own.
fn is_snapshot(call: &s3::Call) -> bool {
    call.key.contains("/ltx/")
        && call.key.contains("/0009/")
        && call.is_class_a()
        && call.op != "LIST"
}

/// The application writes through both nodes all the time. No request fails, and what is
/// written after the restore stays. The point before the restore undoes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_goes_back_while_the_application_writes() {
    let fleet = std::sync::Arc::new(Fleet::deployed().await);
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = std::sync::Arc::new(fleet.node_with("a", &env).await);
    let other = std::sync::Arc::new(fleet.node_with("b", &env).await);
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers = [(node.clone(), 1000), (other.clone(), 100_000)].map(|(through, from)| {
        let (fleet, stop) = (fleet.clone(), stop.clone());
        tokio::spawn(async move {
            let mut next = from;
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                let sql = format!("INSERT INTO kept VALUES ({next})");
                fleet.exec_ok(&through, &sql).await;
                next += 1;
            }
            next - from
        })
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Asked at the node that does not have it.
    let (status, done) = fleet.restore(&other, &scope, "one", &first).await;
    assert_eq!((status, &done["done"]), (200, &json!(true)), "{done}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut written = 0;
    for writer in writers {
        written += writer.await.unwrap();
    }
    let rows = fleet.numbers(&node).await;
    assert_eq!(rows[0], 1);
    // Those from before are gone, and those from after are there without a gap.
    let after: Vec<_> = rows[1..].iter().filter(|x| **x < 100_000).collect();
    assert!(!after.is_empty() && *after[0] > 1000, "{rows:?}");
    assert!(
        after.windows(2).all(|two| *two[0] + 1 == *two[1]),
        "{rows:?}"
    );
    assert!((rows.len() as i64) < written, "{written} {rows:?}");

    for asked in [&node, &other] {
        let last = fleet.ended(asked, &scope, "one").await;
        assert_eq!(last["now"], done["now"], "{last}");
        assert_eq!(
            last["previous_bookmark"], done["previous_bookmark"],
            "{last}"
        );
        assert_eq!(fleet.ended(asked, &scope, "two").await["state"], "none");
    }
    // The same id is the same restore, and changes nothing again.
    let epoch = fleet.epoch(&scope).await;
    let (_, again) = fleet.restore(&node, &scope, "one", &first).await;
    assert_eq!(
        (&again["done"], &again["now"]),
        (&json!(true), &done["now"])
    );
    assert_eq!(fleet.epoch(&scope).await, epoch);

    let before = done["previous_bookmark"].as_str().unwrap();
    let (_, undone) = fleet.restore(&node, &scope, "two", before).await;
    assert_eq!(undone["done"], true, "{undone}");
    let rows = fleet.numbers(&other).await;
    assert_eq!(rows[..2], [1, 1000], "{rows:?}");
}

/// The node is killed while the snapshot is on its way, again and again. The database is
/// the old one or the restored one each time, and the history says which.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kill_in_the_middle_leaves_the_old_database_or_the_restored_one() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let mut node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
    let (mut old, mut restored) = (0, 0);
    for (n, delay) in [0, 60, 100, 140, 200, 400].into_iter().enumerate() {
        let seen = fleet.point(&scope).await;
        let query = format!("id={n}&bookmark={first}&seen={seen}");
        let url = format!("{}/data/{scope}/restore?{query}", node.internal);
        let request = fleet.http.post(url).bearer_auth("first").send();
        let answer = async {
            if let Ok(answer) = request.await {
                let _ = answer.text().await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_millis(delay), answer).await;
        node.process.kill().await.unwrap();
        node = fleet.node_with("a", &env).await;
        let end = fleet.end_soon(&node, &scope, &n.to_string()).await;
        let rows = fleet.numbers_soon(&node).await;
        match end["state"].as_str().unwrap() {
            "done" => assert_eq!(rows, [1], "after {delay} ms: {end}"),
            // The request did not arrive.
            "failed" | "none" => assert_eq!(rows, [1, 2], "after {delay} ms: {end}"),
            "unknown" => assert!(rows == [1] || rows == [1, 2], "{rows:?}"),
            _ => panic!("{end}"),
        }
        if rows == [1] {
            restored += 1;
            fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
        } else {
            old += 1;
        }
    }
    assert!(old > 0 && restored > 0, "{old} {restored}");
}

/// Everything about a cell that is closed: a question is answered at once, by each node, a
/// second restore is refused, and an alarm that is due does not open the old database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_cell_answers_and_its_alarm_waits() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let other = fleet.node_with("b", &env).await;
    let (scope, _) = fleet.visit(&node).await;
    let first = fleet.point(&scope).await;
    let ring = fleet.http.get(format!("{}/ring", node.public)).send().await;
    assert_eq!(ring.unwrap().status(), 200);
    let before = fleet.epoch(&scope).await;
    let held = |call: &s3::Call| match is_snapshot(call) {
        true => s3::Fault::Hold,
        false => s3::Fault::None,
    };
    // The eviction writes a snapshot of its own, into the epoch before.
    let opens = format!("/e{}/", before + 1);
    fleet
        .s3
        .misbehave(move |call| match call.key.contains(&opens) {
            true => held(call),
            false => s3::Fault::None,
        });
    let restore = fleet.restore(&node, &scope, "one", &first);
    let looks = async {
        fleet.until_writing(&node, &scope, "one").await;
        fleet.until_writing(&other, &scope, "one").await;
        for asked in [&node, &other] {
            let begun = Instant::now();
            let (status, refused) = fleet
                .restore_seen(asked, &scope, "two", &first, &first)
                .await;
            assert_eq!(
                (status, &refused["state"]),
                (409, &json!("not_run")),
                "{refused}"
            );
            assert!(
                begun.elapsed() < Duration::from_secs(1),
                "{:?}",
                begun.elapsed()
            );
        }
        // The alarm rings each 200 ms, and is due several times.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(fleet.epoch(&scope).await, before + 1);
        fleet.s3.behave();
    };
    let ((_, done), ()) = tokio::join!(restore, looks);
    assert_eq!(done["done"], true, "{done}");
    // The point is from before the alarm. The visit constructs the object once more.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(fleet.visit(&node).await.1, 2);
}

/// An alarm that comes due while the cell is closed waits, and rings once on the restored
/// database, which has it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_of_the_closed_time_rings_once_after_it() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let (scope, built) = fleet.visit(&node).await;
    assert_eq!(built, 1);
    let before = fleet.epoch(&scope).await;
    let once = fleet.http.get(format!("{}/once", node.public)).send().await;
    assert_eq!(once.unwrap().status(), 200);
    // From here to the phase no program starts, and no client of the bucket opens: on macOS
    // that asks the system for its certificates.
    let armed = Instant::now();
    let to = fleet.point_now(&scope);
    let opens = format!("/e{}/", before + 1);
    fleet.s3.misbehave(
        move |call| match is_snapshot(call) && call.key.contains(&opens) {
            true => s3::Fault::Hold,
            false => s3::Fault::None,
        },
    );
    let restore = fleet.restore_seen(&node, &scope, "one", &to, &to);
    let looks = async {
        let begun = armed.elapsed();
        let seen = fleet.until_writing(&node, &scope, "one").await;
        let late = armed.elapsed() >= Duration::from_millis(2500);
        assert!(
            !late,
            "asked {begun:?} after the alarm was set, then {seen:?}"
        );
        tokio::time::sleep(Duration::from_secs(4).saturating_sub(armed.elapsed())).await;
        assert_eq!(fleet.epoch(&scope).await, before + 1);
        fleet.s3.behave();
    };
    let ((_, done), ()) = tokio::join!(restore, looks);
    assert_eq!(done["done"], true, "{done}");
    // The point has one row. The object is constructed once more, and the alarm adds one.
    for wait in [2, 1] {
        tokio::time::sleep(Duration::from_secs(wait)).await;
        assert_eq!(fleet.visit(&node).await.1, 3);
    }
}

/// Another owner takes the cell while the snapshot is on its way. It opens the old
/// database, so nobody may hear that the restore is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owner_in_between_is_not_a_restore() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let other = fleet.node_with("b", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
    let opens = format!("/e{}/", fleet.epoch(&scope).await + 1);
    fleet.s3.misbehave(
        move |call| match is_snapshot(call) && call.key.contains(&opens) {
            true => s3::Fault::Refuse,
            false => s3::Fault::None,
        },
    );
    let restore = fleet.restore(&node, &scope, "one", &first);
    let intrude = async {
        fleet.until_writing(&node, &scope, "one").await;
        let epoch = fleet.epoch(&scope).await + 1;
        let record = json!({"node": "", "epoch": epoch}).to_string();
        let key = format!("cells/{scope}/own.json");
        fleet
            .s3
            .open()
            .put(&key, record.into_bytes())
            .await
            .unwrap();
        // Node b opens the old database and writes. Then the snapshot comes, below that.
        assert_eq!(fleet.numbers_soon(&other).await, [1, 2]);
        fleet.exec_ok(&other, "INSERT INTO kept VALUES (3)").await;
        fleet.s3.behave();
    };
    let ((_, end), ()) = tokio::join!(restore, intrude);
    assert_eq!(
        (&end["done"], &end["state"]),
        (&json!(false), &json!("unknown")),
        "{end}"
    );
    let end = fleet.ended(&node, &scope, "one").await;
    assert_eq!(
        (&end["done"], &end["state"]),
        (&json!(false), &json!("unknown")),
        "{end}"
    );
    // The next owner goes on with what that one wrote, and not with the snapshot.
    fleet.evict(&other, &scope).await;
    assert_eq!(fleet.numbers_soon(&other).await, [1, 2, 3]);
}

/// The last writes are only on the disks of two nodes when the restore begins. They are in
/// the point before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_writes_of_a_pair_are_in_the_point_before() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_LOG_FLUSH_MS", "600000")];
    let node = fleet.node_with("a", &env).await;
    let _other = fleet.node_with("b", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    // A cell that leaves writes its rows under its own name.
    fleet.evict(&node, &scope).await;
    fleet.numbers_soon(&node).await;
    let first = fleet.point(&scope).await;
    for n in 2..6 {
        fleet
            .exec_ok(&node, &format!("INSERT INTO kept VALUES ({n})"))
            .await;
    }
    let (_, done) = fleet.restore(&node, &scope, "one", &first).await;
    assert_eq!(done["done"], true, "{done}");
    assert_eq!(fleet.numbers_soon(&node).await, [1]);
    let before = done["previous_bookmark"].as_str().unwrap();
    let (_, undone) = fleet.restore(&node, &scope, "two", before).await;
    assert_eq!(undone["done"], true, "{undone}");
    assert_eq!(fleet.numbers_soon(&node).await, [1, 2, 3, 4, 5]);
}

impl Fleet {
    async fn end_soon(&self, node: &Node, scope: &str, id: &str) -> Value {
        let path = format!("/data/{scope}/restore?id={id}");
        let begun = Instant::now();
        loop {
            let (status, end) = self.get(node, &path, Some("first")).await;
            if status == 200 && end["state"] != "running" {
                return end;
            }
            assert!(begun.elapsed().as_secs() < 40, "{end}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub(super) async fn numbers_soon(&self, node: &Node) -> Vec<i64> {
        let begun = Instant::now();
        loop {
            let answer = self.http.get(format!("{}/rows", node.public)).send().await;
            let answer = answer.unwrap();
            if answer.status() == 200 {
                let rows: Vec<Value> = answer.json().await.unwrap();
                return rows.iter().map(|row| row["x"].as_i64().unwrap()).collect();
            }
            assert!(begun.elapsed().as_secs() < 40, "{:?}", answer.text().await);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_that_cannot_begin_changes_nothing() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    for to in ["", "7", "0000000000000001-0000000000000000"] {
        let (status, refused) = fleet.restore(&node, &scope, "one", to).await;
        assert_eq!(
            (status, &refused["state"]),
            (400, &json!("not_run")),
            "{to}"
        );
    }
    let nowhere = "0000000000000009-0000000000000009";
    let (_, failed) = fleet.restore(&node, &scope, "one", nowhere).await;
    assert_eq!(failed["state"], "failed", "{failed}");
    assert!(failed["error"]
        .as_str()
        .unwrap()
        .contains("no transaction 9 of epoch 9"));
    assert_eq!(fleet.numbers(&node).await, [1]);
    assert_eq!(fleet.ended(&node, &scope, "one").await["state"], "failed");
}

/// The object restarts with what its database had then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_goes_back() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let (scope, built) = fleet.visit(&node).await;
    assert_eq!(built, 1);
    let first = fleet.point(&scope).await;
    fleet.evict(&node, &scope).await;
    assert_eq!(fleet.visit(&node).await.1, 2);
    let (_, done) = fleet.restore(&node, &scope, "one", &first).await;
    assert_eq!(done["done"], true, "{done}");
    assert_eq!(fleet.visit(&node).await.1, 2);
}

/// A pair keeps its last writes in bundles. Each is a point there: for the command, also
/// when no node runs, and for a restore through the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_write_of_a_pair_is_a_point() {
    let fleet = Fleet::deployed().await;
    let mut node = fleet.node("a").await;
    let mut other = fleet.node("b").await;
    let scope = fleet.numbered(&node).await;
    let mut points = Vec::new();
    for n in 1..4 {
        fleet
            .exec_ok(&node, &format!("INSERT INTO kept VALUES ({n})"))
            .await;
        // The next bundle comes within two seconds.
        tokio::time::sleep(Duration::from_millis(2500)).await;
        points.push(fleet.point(&scope).await);
    }
    // The nodes know the last write at once, and an earlier time has an earlier point.
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (4)").await;
    let path = format!("/data/{scope}/history");
    for asked in [&node, &other] {
        let (status, now) = fleet.get(asked, &path, Some("first")).await;
        assert_eq!(status, 200, "{now}");
        assert!(
            now["point"]["bookmark"].as_str().unwrap() > points[2].as_str(),
            "{now}"
        );
        let at = now["point"]["at_ms"].as_i64().unwrap() - 1;
        let earlier = format!("{path}?timestamp={at}");
        let (_, then) = fleet.get(asked, &earlier, Some("first")).await;
        assert_eq!(then["point"]["bookmark"], points[2].as_str(), "{then}");
    }
    assert!(points.windows(2).all(|two| two[0] < two[1]), "{points:?}");
    let (_, done) = fleet.restore(&node, &scope, "one", &points[1]).await;
    assert_eq!(done["done"], true, "{done}");
    assert_eq!(fleet.numbers_soon(&node).await, [1, 2]);
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (9)").await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let last = fleet.point(&scope).await;
    node.process.kill().await.unwrap();
    other.process.kill().await.unwrap();
    assert_eq!(fleet.point(&scope).await, last);
    assert!(
        last.as_str() > done["now"].as_str().unwrap(),
        "{last} {done}"
    );

    // Nothing runs, and the database of a point is a file, also of one in a bundle.
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("point.sqlite3");
    let path = file.to_str().unwrap();
    let to = [
        "cell",
        "file",
        &scope,
        "--bookmark",
        &last,
        "--output",
        path,
    ];
    fleet.cli(&to).await;
    let db = rusqlite::Connection::open(&file).unwrap();
    let mut rows = db.prepare("SELECT x FROM kept ORDER BY x").unwrap();
    let rows = rows.query_map([], |row| row.get::<_, i64>(0)).unwrap();
    assert_eq!(rows.map(Result::unwrap).collect::<Vec<_>>(), [1, 2, 9]);
    let list = ["cell", "list", "__D1Database", "--sizes", "--json"];
    let listed = fleet.cli(&list).await;
    let bytes = |name: &str| listed[name].as_u64().unwrap();
    assert!(
        bytes("bytes") >= 4096 && bytes("history_bytes") > 0,
        "{listed}"
    );
}

/// A question about the history makes no cell, and a time that is none is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_about_the_history_changes_nothing() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let scope = fleet.numbered(&node).await;
    let path = format!("/data/{scope}/history");
    for query in [
        "?timestamp=yesterday",
        "?timestamp=",
        "?at=1",
        "?timestamp=1&timestamp=2",
    ] {
        let (status, refused) = fleet
            .get(&node, &format!("{path}{query}"), Some("first"))
            .await;
        assert_eq!(
            (status, &refused["state"]),
            (400, &json!("not_run")),
            "{query}: {refused}"
        );
    }
    // Before the first point there is none, and the answer names the first one.
    let (status, early) = fleet
        .get(&node, &format!("{path}?timestamp=1"), Some("first"))
        .await;
    assert_eq!((status, &early["point"]), (200, &Value::Null), "{early}");
    assert!(early["earliest"]["bookmark"].is_string(), "{early}");

    let missing = format!("__D1Database:{}", "0".repeat(64));
    let path = format!("/data/{missing}/history");
    let (status, _) = fleet.get(&node, &path, Some("first")).await;
    assert_eq!(status, 404);
    assert!(fleet.s3.keys("").iter().all(|key| !key.contains(&missing)));
}

/// The first write of a node that comes after a killed one is a point of its own, and not
/// one with the second write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_write_after_a_kill_is_a_point() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket"), ("CELLD_LOG_FLUSH_MS", "3")];
    let mut node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (0)").await;
    let directory = tempfile::tempdir().unwrap();
    for n in [1, 3, 5] {
        node.process.kill().await.unwrap();
        node = fleet.node_with("a", &env).await;
        fleet.numbers_soon(&node).await;
        for write in [n, n + 1] {
            let sql = format!("INSERT INTO kept VALUES ({write})");
            fleet.exec_ok(&node, &sql).await;
            let point = fleet.point(&scope).await;
            let file = directory.path().join(format!("{write}.sqlite3"));
            let path = file.to_str().unwrap();
            fleet
                .cli(&[
                    "cell",
                    "file",
                    &scope,
                    "--bookmark",
                    &point,
                    "--output",
                    path,
                ])
                .await;
            let last: i64 = rusqlite::Connection::open(&file)
                .unwrap()
                .query_row("SELECT max(x) FROM kept", [], |row| row.get(0))
                .unwrap();
            assert_eq!(last, write, "{point}");
        }
    }
}

/// Both kinds of search work on the restored database. Its pages come back as they were,
/// so nothing builds their tables anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_works_after_a_restore() {
    let fleet = Fleet::deployed().await;
    let node = fleet.node("a").await;
    let scope = fleet.numbered(&node).await;
    for sql in [
        "CREATE VIRTUAL TABLE docs USING fts5(body)",
        "CREATE VIRTUAL TABLE vecs USING vec0(embedding float[2])",
        "INSERT INTO docs VALUES ('call me ishmael')",
        "INSERT INTO vecs (rowid, embedding) VALUES (7, '[1,2]')",
    ] {
        fleet.exec_ok(&node, sql).await;
    }
    let path = format!("/data/{scope}/history");
    let (_, found) = fleet.get(&node, &path, Some("first")).await;
    let point = found["point"]["bookmark"].as_str().unwrap().to_owned();
    fleet.exec_ok(&node, "DROP TABLE docs").await;
    fleet.exec_ok(&node, "DROP TABLE vecs").await;
    let (_, done) = fleet.restore(&node, &scope, "one", &point).await;
    assert_eq!(done["done"], true, "{done}");
    for sql in [
        "INSERT INTO docs VALUES ('ishmael again')",
        "INSERT INTO vecs (rowid, embedding) VALUES (8, '[9,9]')",
        "INSERT INTO kept SELECT 100 + count(*) FROM docs WHERE docs MATCH 'ishmael'",
        "INSERT INTO kept SELECT rowid FROM vecs WHERE embedding MATCH '[1,2]' AND k = 1",
    ] {
        fleet.exec_ok(&node, sql).await;
    }
    assert_eq!(fleet.numbers(&node).await, [7, 102]);
}

/// A request that comes again, or late, restores nothing. What was written since stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_request_does_not_restore_again() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
    let seen = fleet.point(&scope).await;
    let (_, one) = fleet.restore(&node, &scope, "one", &first).await;
    let (_, two) = fleet.restore(&node, &scope, "two", &seen).await;
    assert_eq!((&one["done"], &two["done"]), (&json!(true), &json!(true)));
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (3)").await;

    // The first one comes again, and hears how it ended.
    let (status, late) = fleet
        .restore_seen(&node, &scope, "one", &first, &seen)
        .await;
    assert_eq!((status, &late["now"]), (200, &one["now"]), "{late}");
    assert_eq!(late["earlier"], Value::Null, "{late}");
    assert_eq!(fleet.ended(&node, &scope, "one").await["now"], one["now"]);
    // The same name for another point, then and now.
    for id in ["one", "two"] {
        let to = [&seen, &first][usize::from(id == "two")];
        let (status, other) = fleet.restore(&node, &scope, id, to).await;
        assert_eq!((status, &other["state"]), (409, &json!("not_run")), "{id}");
    }
    // One that nobody knows, whose caller saw the cell before the restores.
    let old = fleet.restore_seen(&node, &scope, "zero", &first, &seen);
    let (status, refused) = old.await;
    assert_eq!(
        (status, &refused["state"]),
        (409, &json!("not_run")),
        "{refused}"
    );
    let url = format!(
        "{}/data/{scope}/restore?id=new&bookmark={first}",
        node.internal
    );
    let blind = fleet.http.post(url).bearer_auth("first").send().await;
    assert_eq!(blind.unwrap().status(), 400);
    assert_eq!(fleet.numbers_soon(&node).await, [1, 2, 3]);
}

/// The node stands still while it puts the old state together, for longer than its lease.
/// Another node says that the restore failed, and that stays true when the first goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_goes_on_after_its_lease_restores_nothing() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket"), ("CELLD_TTL_MS", "3000")];
    let node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
    let other = fleet.node_with("b", &env).await;
    let seen = fleet.point(&scope).await;
    fleet.hold_the_record();
    let send = |signal: &str| {
        let pid = node.process.id().unwrap().to_string();
        let sent = std::process::Command::new("kill")
            .args([signal, &pid])
            .status();
        assert!(sent.unwrap().success());
    };
    let query = format!("id=one&bookmark={first}&seen={seen}");
    let url = format!("{}/data/{scope}/restore?{query}", node.internal);
    let request = tokio::spawn(fleet.http.post(url).bearer_auth("first").send());
    let begun = Instant::now();
    while fleet.ended(&other, &scope, "one").await["phase"] != "building" {
        assert!(begun.elapsed().as_secs() < 20);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fleet.until_recorded(&scope).await;
    // It reads the answer to its first write only when it goes on.
    send("-STOP");
    fleet.s3.behave();
    let begun = Instant::now();
    let failed = loop {
        // Until its lease is over, the question goes to the node that stands still.
        let ask = fleet.ended(&other, &scope, "one");
        if let Ok(end) = tokio::time::timeout(Duration::from_secs(1), ask).await {
            break end;
        }
        assert!(begun.elapsed().as_secs() < 30);
    };
    assert_eq!(failed["state"], "failed", "{failed}");
    send("-CONT");
    let _ = tokio::time::timeout(Duration::from_secs(10), request).await;
    assert_eq!(fleet.numbers_soon(&other).await, [1, 2]);
    assert_eq!(fleet.ended(&other, &scope, "one").await["state"], "failed");
}

/// The node dies while it puts the old state together, and another one opens the cell in
/// the epoch that the restore wanted. Its objects there are no restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_owner_is_not_taken_for_a_restore() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket"), ("CELLD_TTL_MS", "3000")];
    let mut node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
    let other = fleet.node_with("b", &env).await;
    let seen = fleet.point(&scope).await;
    fleet.hold_the_record();
    let query = format!("id=one&bookmark={first}&seen={seen}");
    let url = format!("{}/data/{scope}/restore?{query}", node.internal);
    let request = tokio::spawn(fleet.http.post(url).bearer_auth("first").send());
    let begun = Instant::now();
    while fleet.ended(&node, &scope, "one").await["phase"] != "building" {
        assert!(begun.elapsed().as_secs() < 20);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fleet.until_recorded(&scope).await;
    node.process.kill().await.unwrap();
    fleet.s3.behave();
    let _ = request.await;
    assert_eq!(fleet.numbers_soon(&other).await, [1, 2]);
    fleet.exec_ok(&other, "INSERT INTO kept VALUES (3)").await;
    // An eviction writes the whole database into the epoch.
    fleet.evict(&other, &scope).await;
    let end = fleet.end_soon(&other, &scope, "one").await;
    assert_eq!(end["state"], "failed", "{end}");
    assert_eq!(fleet.numbers_soon(&other).await, [1, 2, 3]);
}

/// The node lives, and only its lease looked over. Another node looks for the snapshot just
/// before it is there, and at the owner just after the restore has given the epoch back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_that_ends_during_the_question_has_not_failed() {
    use std::sync::atomic::{AtomicBool, AtomicU8, Ordering::SeqCst};
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (2)").await;
    let other = fleet.node_with("b", &env).await;
    let bucket = fleet.s3.open();
    let (lease, _) = bucket.get("nodes/a.json").await.unwrap().unwrap();
    let mut lease: Value = serde_json::from_slice(&lease).unwrap();
    lease["expires_ms"] = json!(1);
    let lease: &'static str = Box::leak(lease.to_string().into_boxed_str());
    let epoch = fleet.epoch(&scope).await + 1;
    // 0: no snapshot gets there. 1: it does. 2: the other node hears of its first look.
    let step = std::sync::Arc::new(AtomicU8::new(0));
    let has_looked = std::sync::Arc::new(AtomicBool::new(false));
    let (now, looked) = (step.clone(), has_looked.clone());
    let objects = format!("/ltx/e{epoch}");
    fleet.s3.misbehave(move |call| {
        let step = now.load(SeqCst);
        if call.op == "GET" && call.key.ends_with("nodes/a.json") {
            return s3::Fault::Say(lease);
        }
        if call.op == "LIST" && call.key.contains(&objects) && step < 2 {
            looked.store(true, SeqCst);
            return s3::Fault::Hold;
        }
        if is_snapshot(call) && call.key.contains(&objects) && step == 0 {
            return s3::Fault::Refuse;
        }
        match !call.is_read() && call.key.ends_with("/own.json") && step > 0 {
            true => s3::Fault::Hold,
            false => s3::Fault::None,
        }
    });
    let restore = fleet.restore(&node, &scope, "one", &first);
    let question = async {
        fleet.until_writing(&node, &scope, "one").await;
        let end = fleet.ended(&other, &scope, "one");
        let restored = async {
            let begun = Instant::now();
            while !has_looked.load(SeqCst) {
                assert!(begun.elapsed().as_secs() < 20, "nobody looks");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            step.store(1, SeqCst);
            let key = format!("cells/{scope}/own.json");
            loop {
                let (record, _) = bucket.get(&key).await.unwrap().unwrap();
                let record: Value = serde_json::from_slice(&record).unwrap();
                if (&record["node"], &record["epoch"]) == (&json!(""), &json!(epoch)) {
                    break;
                }
                assert!(begun.elapsed().as_secs() < 40, "{record}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            step.store(2, SeqCst);
        };
        let (end, ()) = tokio::join!(end, restored);
        fleet.s3.behave();
        end
    };
    let ((_, done), end) = tokio::join!(restore, question);
    assert_eq!(end["state"], "done", "{end}");
    assert_eq!(done["now"], end["now"], "{done}");
    assert_eq!(fleet.numbers_soon(&other).await, [1]);
}

/// `/idle` counts a restore and SQL on the node that is asked and on the owner, until they
/// have ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_and_sql_are_work_on_both_nodes() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let owner = fleet.node_with("a", &env).await;
    let other = fleet.node_with("b", &env).await;
    let (scope, _) = fleet.visit(&owner).await;
    let point = fleet.point(&scope).await;
    let requests = async |node: &Node| {
        let (_, idle) = fleet.get(node, "/idle", Some("first")).await;
        idle["work"]["requests"].as_u64().unwrap()
    };
    let until = async |works: bool| {
        for node in [&owner, &other] {
            let begun = Instant::now();
            while (requests(node).await > 0) != works {
                assert!(begun.elapsed().as_secs() < 20, "works: {works}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    until(false).await;

    let endless = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) \
                   SELECT count(*) FROM n";
    let url = format!("{}/data/{scope}/sql", other.internal);
    let sql = fleet.http.post(url).bearer_auth("first");
    let sql = sql.body(json!({ "sql": endless }).to_string()).send();
    let sql = tokio::spawn(async move { sql.await.unwrap().text().await });
    until(true).await;
    assert!(!sql.is_finished());
    // The caller goes away, and a read ends with it.
    sql.abort();
    until(false).await;

    fleet.hold_the_record();
    let restore = fleet.restore_seen(&other, &scope, "one", &point, &point);
    let looks = async {
        fleet.until_recorded(&scope).await;
        until(true).await;
        fleet.s3.behave();
    };
    let ((status, end), ()) = tokio::join!(restore, looks);
    assert_eq!(status, 200, "{end}");
    until(false).await;
}

/// A restore that is undone gives the same file, byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_that_is_undone_gives_the_same_file() {
    let fleet = Fleet::deployed().await;
    let env = [("CELLD_DURABILITY", "bucket")];
    let node = fleet.node_with("a", &env).await;
    let scope = fleet.numbered(&node).await;
    fleet.exec_ok(&node, "INSERT INTO kept VALUES (1)").await;
    let first = fleet.point(&scope).await;
    for sql in [
        "CREATE VIRTUAL TABLE docs USING fts5(body)",
        "CREATE VIRTUAL TABLE vecs USING vec0(embedding float[2])",
        "CREATE TABLE large (id INTEGER PRIMARY KEY, n, body BLOB)",
        "INSERT INTO docs VALUES ('call me ishmael')",
        "INSERT INTO vecs (rowid, embedding) VALUES (7, '[1,2]')",
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
         INSERT INTO large SELECT i, 9007199254740993 + i, randomblob(1000) FROM n",
        "DELETE FROM large WHERE id % 3 = 0",
    ] {
        fleet.exec_ok(&node, sql).await;
    }
    let bucket = fleet.s3.open();
    let file = async |name: &str, bookmark: &Value| {
        let path = fleet.root.path().join(name);
        let point = bookmark.as_str().unwrap().parse().unwrap();
        let at = celld::cell_file::At::Point(point);
        let written = celld::cell_file::write(&bucket, &scope, at, &path).await;
        written.unwrap();
        std::fs::read(path).unwrap()
    };
    let text = async || {
        let answer = fleet.export(&node, &scope, "").await;
        assert_eq!(answer.status(), 200);
        answer.text().await.unwrap()
    };
    let before = text().await;
    let (_, done) = fleet.restore(&node, &scope, "one", &first).await;
    assert_eq!(done["done"], true, "{done}");
    assert_eq!(fleet.numbers(&node).await, [1]);
    assert_ne!(text().await, before);
    let previous = &done["previous_bookmark"];
    let old = file("old.sqlite3", previous).await;
    let (_, undone) = fleet
        .restore(&node, &scope, "two", previous.as_str().unwrap())
        .await;
    assert_eq!(undone["done"], true, "{undone}");
    let new = file("new.sqlite3", &undone["now"]).await;
    assert!(
        old.len() > 2_000_000 && old == new,
        "{} {}",
        old.len(),
        new.len()
    );
    // The export ends with the bookmark of its own point.
    let rows = |text: &str| text.lines().filter(|line| !line.starts_with("--")).count();
    let after = text().await;
    assert_eq!(rows(&after), rows(&before));
    let same = after
        .lines()
        .zip(before.lines())
        .all(|(a, b)| a == b || a.starts_with("--"));
    assert!(same);
}
