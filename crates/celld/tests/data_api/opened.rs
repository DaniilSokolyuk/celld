// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A database that is opened and only read has no new point. So the last one that a caller
//! has seen is still the last, and whoever writes first in a new epoch makes the next.

use super::*;

/// In the bucket as one image, or as a chain that each epoch goes on with.
const PADS: [(&str, u32); 2] = [("small", 0), ("large", 6)];

impl Fleet {
    async fn padded(&self, node: &Node, megabytes: u32) -> String {
        let scope = self.numbered(node).await;
        self.exec_ok(node, "CREATE TABLE pad (body)").await;
        for _ in 0..megabytes {
            self.exec_ok(node, "INSERT INTO pad VALUES (randomblob(1000000))")
                .await;
        }
        scope
    }

    /// Close the database wherever it is open, and open it again at `node`.
    async fn opened_again(&self, nodes: &[&Node], node: &Node, scope: &str) -> Vec<i64> {
        let epoch = self.epoch(scope).await;
        for each in nodes {
            // A node refuses while something still asks the object.
            let begun = std::time::Instant::now();
            while self.evict(each, scope).await != 200 {
                assert!(begun.elapsed().as_secs() < 20, "it does not close");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        let rows = self.numbers_soon(node).await;
        assert!(self.epoch(scope).await > epoch, "it was not closed");
        rows
    }

    /// The last point, by the command and by each node.
    async fn point_of_all(&self, nodes: &[&Node], scope: &str) -> String {
        let point = self.point(scope).await;
        for node in nodes {
            let path = format!("/data/{scope}/history");
            let (_, now) = self.get(node, &path, Some("first")).await;
            assert_eq!(now["point"]["bookmark"], point.as_str(), "{now}");
        }
        point
    }

    async fn rows_of_file(&self, scope: &str, bookmark: &str) -> Vec<i64> {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("point.sqlite3");
        let to = file.to_str().unwrap();
        let made = [
            "cell",
            "file",
            scope,
            "--bookmark",
            bookmark,
            "--output",
            to,
        ];
        self.cli(&made).await;
        let db = rusqlite::Connection::open(&file).unwrap();
        let mut rows = db.prepare("SELECT x FROM kept ORDER BY x").unwrap();
        let rows = rows.query_map([], |row| row.get(0)).unwrap();
        rows.map(Result::unwrap).collect()
    }
}

async fn a_caller_that_has_looked_may_restore(pair: bool) {
    for (name, megabytes) in PADS {
        let fleet = Fleet::deployed().await;
        let durability = if pair { "fleet" } else { "bucket" };
        // A restore leaves an entry for the scan for alarms. If the scan of the other node
        // comes while the next restore has the object closed, that node opens it, and the
        // restore says "nothing is changed, try again".
        let env = [
            ("CELLD_DURABILITY", durability),
            ("CELLD_WAKER_TICK_MS", "3600000"),
        ];
        let first = fleet.node_with("a", &env).await;
        let second = fleet.node_with("b", &env).await;
        let nodes = [&first, &second];
        let scope = fleet.padded(&first, megabytes).await;
        fleet.exec_ok(&first, "INSERT INTO kept VALUES (1)").await;
        assert_eq!(fleet.opened_again(&nodes, &first, &scope).await, [1]);
        let one = fleet.point_of_all(&nodes, &scope).await;
        fleet.exec_ok(&first, "INSERT INTO kept VALUES (2)").await;
        assert_eq!(fleet.opened_again(&nodes, &first, &scope).await, [1, 2]);
        let two = fleet.point_of_all(&nodes, &scope).await;
        assert!(two > one, "{name}");

        for _ in 0..3 {
            assert_eq!(fleet.opened_again(&nodes, &second, &scope).await, [1, 2]);
            assert_eq!(fleet.point_of_all(&nodes, &scope).await, two, "{name}");
        }
        // The point is in an epoch that is gone, and the one that is open has no object.
        assert_eq!(fleet.rows_of_file(&scope, &two).await, [1, 2]);
        assert_eq!(fleet.rows_of_file(&scope, &one).await, [1]);
        let (_, done) = fleet.restore_seen(&first, &scope, "back", &one, &two).await;
        assert_eq!(done["done"], true, "{name}: {done}");
        assert_eq!(done["previous_bookmark"], two.as_str(), "{name}");
        assert_eq!(fleet.numbers_soon(&first).await, [1]);
        let now = done["now"].as_str().unwrap();
        assert_eq!(fleet.opened_again(&nodes, &first, &scope).await, [1]);
        assert_eq!(fleet.point_of_all(&nodes, &scope).await, now, "{name}");

        // Somebody writes, and then the caller has to look again.
        fleet.exec_ok(&first, "INSERT INTO kept VALUES (3)").await;
        // A node waits until the bucket has the write. Before that a caller cannot see it.
        let path = format!("/data/{scope}/history");
        let (_, looked) = fleet.get(&second, &path, Some("first")).await;
        let last = looked["point"]["bookmark"].as_str().unwrap();
        let (status, refused) = fleet.restore_seen(&first, &scope, "again", &two, now).await;
        assert_eq!(status, 409, "{name}: {refused}");
        let (_, undone) = fleet.restore_seen(&first, &scope, "undo", &two, last).await;
        assert_eq!(undone["done"], true, "{name}: {undone}");
        assert_eq!(fleet.numbers_soon(&second).await, [1, 2]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_leaves_the_point_that_a_caller_has_seen() {
    a_caller_that_has_looked_may_restore(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_in_a_pair_leaves_the_point_that_a_caller_has_seen() {
    a_caller_that_has_looked_may_restore(true).await;
}

/// The first write of an epoch comes from outside. Its node dies right after the answer,
/// and the next owner has it.
async fn outside_writes_first(pair: bool) {
    for (name, megabytes) in PADS {
        let fleet = Fleet::deployed().await;
        let durability = if pair { "fleet" } else { "bucket" };
        let env = [("CELLD_DURABILITY", durability), ("CELLD_TTL_MS", "4000")];
        let mut owner = fleet.node_with("a", &env).await;
        let scope = fleet.padded(&owner, megabytes).await;
        fleet.exec_ok(&owner, "INSERT INTO kept VALUES (1)").await;
        let mut other = fleet.node_with("b", &env).await;
        let mut rows = vec![1];
        for (n, way) in ["import", "sql", "import", "sql"].into_iter().enumerate() {
            let context = format!("{name}, pair {pair}, {way}");
            let opened = fleet.opened_again(&[&owner, &other], &owner, &scope).await;
            assert_eq!(opened, rows, "{context}");
            let before = fleet.point(&scope).await;
            let value = 10 + n as i64;
            let sql = format!("INSERT INTO kept VALUES ({value})");
            let failed = format!("{sql}; INSERT INTO missing VALUES (1);");
            let line = |sql: &str| json!({ "sql": sql }).to_string();
            if way == "import" {
                let id = |of: &str| format!("id={of}{n}");
                let (_, end) = fleet.import(&owner, &scope, &id("bad"), failed).await;
                assert_eq!(end["state"], "failed", "{context}: {end}");
                assert_eq!(fleet.point(&scope).await, before, "{context}");
                let (_, end) = fleet
                    .import(&owner, &scope, &id("good"), format!("{sql};"))
                    .await;
                assert_eq!(end["done"], true, "{context}: {end}");
            } else {
                let half = [line(&sql), line("INSERT INTO missing VALUES (1)")].join("\n");
                fleet.sql(&owner, &scope, "?write=1", half).await;
                let read = line("SELECT count(*) FROM kept");
                fleet.sql(&owner, &scope, "", read).await;
                assert_eq!(fleet.point(&scope).await, before, "{context}");
                let (status, end) = fleet.sql(&owner, &scope, "?write=1", line(&sql)).await;
                assert_eq!(status, 200, "{context}: {end:?}");
                assert_eq!(end.last().unwrap()["done"], true, "{context}: {end:?}");
            }
            owner.process.kill().await.unwrap();
            let left = rows.clone();
            rows.push(value);
            assert_eq!(fleet.numbers_soon(&other).await, rows, "{context}");
            assert!(fleet.point(&scope).await > before, "{context}");
            assert_eq!(fleet.rows_of_file(&scope, &before).await, left, "{context}");
            // The dead node comes back beside the one that has the database now.
            let back = ["a", "b"][n % 2];
            owner = std::mem::replace(&mut other, fleet.node_with(back, &env).await);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_write_from_outside_stays() {
    outside_writes_first(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_write_from_outside_stays_in_a_pair() {
    outside_writes_first(true).await;
}
