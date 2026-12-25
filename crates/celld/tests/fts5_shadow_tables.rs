// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! FTS5 tables whose shadow tables have a trigger, an index or a foreign key. A
//! write to one ended the node: see `crates/ltx/sqlite/celld_sqlite_guard.h`.

mod support;

use std::time::Duration;

use rusqlite::Connection;
use serde_json::{json, Value};
use support::Dev;

const CONFIG: &str = r#"{
  "name":"search", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "d1_databases":[{"binding":"DB","database_name":"db","database_id":"db"}],
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

/// Runs groups of statements, each group in one transaction, and answers with the
/// rows of the last statement of each group, or with its error. In an object a
/// statement that fails is caught, as an application does that goes on, and a list
/// in a group is a nested transaction; with "undo" at its end it is rolled back.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const values = (rows) => (rows ?? []).map((row) => Object.values(row).join("|"));
const attempt = async (run) => { try { return await run(); } catch (error) { return `error: ${error.message}`; } };

export class Room extends DurableObject {
  born = crypto.randomUUID();
  one(sql) {
    if (sql === "undo") throw new Error("undo");
    try { return values(this.ctx.storage.sql.exec(sql).toArray()); } catch (error) { return `error: ${error.message}`; }
  }
  sync(group) {
    let last;
    for (const sql of group) {
      if (typeof sql === "string") last = this.one(sql);
      else try { this.ctx.storage.transactionSync(() => this.sync(sql)); } catch (error) { if (error.message !== "undo") throw error; }
    }
    return last;
  }
  async transaction(group) {
    let last;
    for (const sql of group) {
      if (typeof sql === "string") last = this.one(sql);
      else try { await this.ctx.storage.transaction(() => this.transaction(sql)); } catch (error) { if (error.message !== "undo") throw error; }
    }
    return last;
  }
  async run(place, groups) {
    const answers = [];
    for (const group of groups) answers.push(await attempt(() => place === "sync"
      ? this.ctx.storage.transactionSync(() => this.sync(group))
      : this.ctx.storage.transaction(() => this.transaction(group))));
    return { answers, born: this.born };
  }
}
export default {
  async fetch(request, { DB, ROOM }) {
    const [, place, name] = new URL(request.url).pathname.split("/");
    if (request.method !== "POST") return new Response("ok");
    const groups = await request.json();
    if (place !== "d1") return Response.json(await ROOM.getByName(`${place}-${name}`).run(place, groups));
    const answers = [];
    for (const group of groups) answers.push(await attempt(async () =>
      values((await DB.batch(group.map((sql) => DB.prepare(sql)))).at(-1).results)));
    return Response.json({ answers });
  },
};
"#;

/// An empty reply, or no reply at all, is a node that has ended.
async fn run(dev: &Dev, place: &str, name: &str, groups: Value) -> Value {
    let url = format!("{}/{place}/{name}", dev.url);
    let reply = reqwest::Client::new().post(url).json(&groups).send().await;
    let reply = reply.unwrap_or_else(|error| panic!("{place}/{name}: the node is gone: {error}"));
    reply.json().await.unwrap()
}

const TABLES: [&str; 2] = [
    "CREATE TABLE t (n NOT NULL UNIQUE)",
    "CREATE VIRTUAL TABLE f USING fts5(a)",
];
const TRIGGER: &str = "CREATE TRIGGER x BEFORE INSERT ON f_data WHEN 0 \
                       BEGIN SELECT RAISE(ABORT, 'never'); END";
const INDEX: &str = "CREATE INDEX ix ON f_data (id)";
const KEY: &str = "CREATE TABLE c (d REFERENCES f_data(id))";
const PLACES: [&str; 3] = ["d1", "sync", "async"];

/// The names of one D1 database do not outlive a check.
const CLEAN: [&str; 4] = [
    "DROP TABLE IF EXISTS c",
    "DROP TABLE IF EXISTS f",
    "DROP TABLE IF EXISTS g",
    "DROP TABLE IF EXISTS t",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fts5_a_schema_on_a_shadow_table_does_not_end_the_node() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let check = "INSERT INTO f(f) VALUES ('integrity-check')";
    let found = "SELECT count(*) FROM f('two')";
    for place in PLACES {
        for (name, extra) in [("trigger", TRIGGER), ("index", INDEX), ("key", KEY)] {
            let groups = json!([
                CLEAN,
                [TABLES[0], TABLES[1], extra],
                [
                    "INSERT INTO f VALUES ('two')",
                    "INSERT INTO t VALUES (1), (2)"
                ],
                [check, found],
                // DROP takes the shadow tables with it, and what stands on them.
                ["DROP TABLE IF EXISTS c", "DROP TABLE f"],
                ["SELECT group_concat(name) FROM sqlite_schema WHERE name GLOB 'f*' OR name GLOB 'ix*'"],
            ]);
            let answers = run(&dev, place, name, groups).await["answers"].take();
            let expected = json!([[], [], [], ["1"], [], [""]]);
            assert_eq!(answers, expected, "{place} {name}");
        }
        let groups = json!([
            CLEAN,
            [
                TABLES[0],
                TABLES[1],
                "CREATE VIRTUAL TABLE g USING fts5(a)",
                INDEX,
                "CREATE INDEX iy ON g_data (id)"
            ],
            [
                "INSERT INTO f VALUES ('two')",
                "INSERT INTO g VALUES ('two')",
                "INSERT INTO t VALUES (1), (2)"
            ],
            [check, "INSERT INTO g(g) VALUES ('integrity-check')", found],
            ["SELECT count(*) FROM g('two')"],
        ]);
        let answers = run(&dev, place, "tables", groups).await["answers"].take();
        assert_eq!(answers, json!([[], [], [], ["1"], ["1"]]), "{place}");
    }
}

/// The rollback of a statement or of a savepoint takes its own writes back and no
/// others: a term that FTS5 wrote out for a savepoint is not a part of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fts5_a_rollback_keeps_the_index_with_its_table() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let search = "SELECT group_concat(a) FROM (SELECT a FROM f('two') ORDER BY rowid)";
    let check = "INSERT INTO f(f) VALUES ('integrity-check')";
    for place in ["sync", "async"] {
        for (name, extra) in [("trigger", TRIGGER), ("index", INDEX), ("key", KEY)] {
            let groups = json!([
                [TABLES[0], TABLES[1], extra, "INSERT INTO t VALUES (1)"],
                // The second row fails, and the application goes on.
                [
                    "INSERT INTO f VALUES ('two a')",
                    "INSERT INTO t VALUES (2), (1)"
                ],
                [search],
                [
                    "INSERT INTO f VALUES ('two b')",
                    [
                        "INSERT INTO f VALUES ('two gone')",
                        "INSERT INTO t VALUES (3), (4)",
                        "undo"
                    ],
                    [
                        "INSERT INTO f VALUES ('two c')",
                        ["INSERT INTO f VALUES ('two d')"]
                    ],
                    search
                ],
                [check, "SELECT group_concat(n) FROM t"],
                [search],
            ]);
            let answers = run(&dev, place, name, groups).await["answers"].take();
            assert!(answers[1].as_str().unwrap().contains("UNIQUE"), "{answers}");
            assert_eq!(answers[2], json!(["two a"]), "{place} {name}");
            assert_eq!(answers[3], json!(["two a,two b,two c,two d"]));
            assert_eq!(answers[4], json!(["1"]));
            assert_eq!(answers[5], answers[3]);
        }
    }
    // A batch that fails leaves nothing, and what was there is still found.
    let groups = json!([
        [
            TABLES[0],
            TABLES[1],
            INDEX,
            "INSERT INTO f VALUES ('two a')"
        ],
        [
            "INSERT INTO f VALUES ('two gone')",
            "INSERT INTO t VALUES (1), (1)"
        ],
        [check, search],
    ]);
    let answers = run(&dev, "d1", "", groups).await["answers"].take();
    assert!(answers[1].as_str().unwrap().contains("UNIQUE"), "{answers}");
    assert_eq!(answers[2], json!(["two a"]));
}

/// Triggers that applications have: they keep an index beside an ordinary table,
/// and they watch the content of an index.
const APPLICATION: [&str; 7] = [
    "CREATE TABLE t (n NOT NULL UNIQUE)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body)",
    "CREATE TABLE seen (id, size)",
    "CREATE VIRTUAL TABLE f USING fts5(a)",
    "CREATE TRIGGER n1 AFTER INSERT ON notes BEGIN INSERT INTO f(rowid, a) VALUES (new.id, new.body); END",
    "CREATE TRIGGER n2 AFTER DELETE ON notes BEGIN DELETE FROM f WHERE rowid = old.id; END",
    "CREATE TRIGGER d1 AFTER INSERT ON f_docsize BEGIN INSERT INTO seen SELECT id, c0 FROM f_content WHERE id = new.id; END",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fts5_triggers_of_an_application_hold_over_a_sleep_and_a_restore() {
    let env = [("CELLD_IDLE_EVICT_S", "1")];
    let mut dev = Dev::start(CONFIG, WORKER, &env).await;
    let read = json!([
        [
            "INSERT INTO f(f) VALUES ('integrity-check')",
            "SELECT group_concat(rowid) FROM f('two')"
        ],
        ["SELECT group_concat(id || size) FROM seen"],
        ["SELECT count(*) FROM notes"],
    ]);
    let expected = json!([["1,3"], ["1two one,2two gone,3two three"], ["2"]]);
    let mut schema = APPLICATION.to_vec();
    schema.extend([TRIGGER, INDEX, KEY]);
    let mut born = Vec::new();
    for place in PLACES {
        let groups = json!([
            schema,
            [
                "INSERT INTO notes (body) VALUES ('two one'), ('two gone'), ('two three')",
                "DELETE FROM notes WHERE id = 2",
                "INSERT INTO t VALUES (1), (2)"
            ],
        ]);
        let made = run(&dev, place, "app", groups).await;
        assert_eq!(made["answers"], json!([[], []]), "{place}");
        born.push(made["born"].clone());
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    for (place, born) in PLACES.into_iter().zip(&born) {
        let slept = run(&dev, place, "app", read.clone()).await;
        assert_eq!(slept["answers"], expected, "{place} after a sleep");
        assert!(
            place == "d1" || slept["born"] != *born,
            "{place} did not sleep"
        );
    }
    // Only the store is left: a new node restores each database from it.
    let project = dev.stop();
    std::fs::remove_dir_all(project.path().join(".celld/dev/runtime")).unwrap();
    dev = Dev::start_in(project, &env).await;
    for place in PLACES {
        let restored = run(&dev, place, "app", read.clone()).await;
        assert_eq!(restored["answers"], expected, "{place} after a restore");
    }
}

/// The store of `celld dev` of v0.6.3-zed.7.ds.5, with one D1 database and one object
/// named "old". Both have a trigger, an index and a key on `f_data` and one row.
const STORE_OF_DS5: &[u8] = include_bytes!("fixtures/fts5-made-by-ds5.sqlite3");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fts5_a_database_of_an_older_version_takes_writes() {
    let project = tempfile::tempdir().unwrap();
    std::fs::write(project.path().join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    let state = project.path().join(".celld/dev");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(state.join("objects.sqlite3"), STORE_OF_DS5).unwrap();
    let dev = Dev::start_in(project, &[]).await;
    for place in ["d1", "sync"] {
        let groups = json!([
            [
                "INSERT INTO f VALUES ('two new')",
                "INSERT INTO t VALUES (1), (2)"
            ],
            [
                "INSERT INTO f(f) VALUES ('integrity-check')",
                "SELECT group_concat(a) FROM (SELECT a FROM f('two') ORDER BY rowid)"
            ],
        ]);
        let answers = run(&dev, place, "old", groups).await["answers"].take();
        assert_eq!(answers, json!([[], ["two of ds.5,two new"]]), "{place}");
    }
}

/// One sequence of random transactions, from `seed`.
fn random_transactions(seed: u64) -> Vec<String> {
    use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};

    let mut random = StdRng::seed_from_u64(seed);
    let text = |random: &mut StdRng| {
        let words = ["two", "twox", "one", "red", "redx", "blue", "ant", "bee"];
        let count = random.gen_range(1..12);
        let words: Vec<_> = (0..count).map(|_| *words.choose(random).unwrap()).collect();
        words.join(" ")
    };
    let mut steps = Vec::new();
    if random.gen_bool(0.5) {
        steps.push("INSERT INTO f(f, rank) VALUES ('pgsz', 32)".to_owned());
    }
    if random.gen_bool(0.3) {
        steps.push("INSERT INTO f(f, rank) VALUES ('secure-delete', 1)".to_owned());
    }
    let mut depth = None;
    for _ in 0..50 {
        let id = random.gen_range(1..13);
        let table = ["f", "g"][random.gen_range(0..2)];
        let (one, two) = (text(&mut random), text(&mut random));
        let level = |random: &mut StdRng, depth: usize| random.gen_range(0..depth);
        steps.push(match (random.gen_range(0..100), depth) {
            (0..=49, None) => {
                depth = Some(0);
                "BEGIN".to_owned()
            }
            (0..=24, _) => format!("INSERT INTO {table}(rowid, a) VALUES ({id}, '{one}')"),
            (25..=32, _) => format!(
                "INSERT OR REPLACE INTO {table}(rowid, a) VALUES ({id}, '{one}'), ({}, '{two}')",
                id + 3
            ),
            (33..=39, _) => format!(
                "UPDATE {table} SET a = '{one}' WHERE rowid % 3 = {}",
                id % 3
            ),
            (40..=45, _) => format!("DELETE FROM {table} WHERE rowid = {id}"),
            // Many of these fail at the second row.
            (46..=55, _) => format!(
                "INSERT INTO t VALUES ({}), ({})",
                random.gen_range(1..30),
                random.gen_range(1..30)
            ),
            (56..=61, _) => format!(
                "INSERT INTO notes VALUES ({id}, '{one}'), ({}, '{two}')",
                id + 1
            ),
            (62..=64, _) => format!("DELETE FROM notes WHERE id < {id}"),
            (65..=74, Some(open)) => {
                depth = Some(open + 1);
                format!("SAVEPOINT s{open}")
            }
            (75..=82, Some(open @ 1..)) => {
                let to = level(&mut random, open);
                depth = Some(to + 1);
                format!("ROLLBACK TO s{to}")
            }
            (83..=88, Some(open @ 1..)) => {
                let to = level(&mut random, open);
                depth = Some(to);
                format!("RELEASE s{to}")
            }
            (89..=92, Some(_)) => {
                depth = None;
                ["COMMIT", "COMMIT", "ROLLBACK"][random.gen_range(0..3)].to_owned()
            }
            (93..=94, _) => format!("INSERT INTO {table}({table}) VALUES ('optimize')"),
            _ => format!("SELECT group_concat(rowid) FROM {table}('two*')"),
        });
    }
    if depth.is_some() {
        steps.push("COMMIT".to_owned());
    }
    for table in ["f", "g"] {
        steps.push(format!(
            "INSERT INTO {table}({table}) VALUES ('integrity-check')"
        ));
        steps.push(format!("SELECT group_concat(rowid || a) FROM {table}"));
        for word in ["two", "twox", "one", "red", "redx", "blue", "ant", "bee"] {
            steps.push(format!("SELECT group_concat(rowid) FROM {table}('{word}')"));
        }
    }
    steps
}

/// The same transactions, with savepoints and statements that fail, answer the same
/// with and without a schema on the shadow tables of two FTS5 tables. A guard that
/// only stops the circle fails here: it loses rows from the index.
#[test]
fn fts5_a_schema_on_shadow_tables_changes_no_answer() {
    const NOTHING: &str = "";
    const SCHEMA: &str = "
        CREATE INDEX i1 ON f_data (id);
        CREATE INDEX i2 ON g_data (id);
        CREATE INDEX i3 ON f_idx (term);
        CREATE TABLE c (d REFERENCES g_data (id));
        CREATE TRIGGER x1 BEFORE INSERT ON f_content WHEN 0 BEGIN SELECT RAISE(ABORT, 'n'); END;
        CREATE TRIGGER x2 AFTER DELETE ON g_docsize WHEN 0 BEGIN SELECT RAISE(ABORT, 'n'); END;";
    let play = |extra: &str, steps: &[String]| -> Vec<String> {
        let database = Connection::open_in_memory().unwrap();
        let schema = "
            CREATE TABLE t (n NOT NULL UNIQUE);
            CREATE TABLE notes (id INTEGER PRIMARY KEY, body);
            CREATE VIRTUAL TABLE f USING fts5(a);
            CREATE VIRTUAL TABLE g USING fts5(a, detail=none);
            CREATE TRIGGER n1 AFTER INSERT ON notes BEGIN
              INSERT INTO f(rowid, a) VALUES (new.id + 1000, new.body);
              INSERT INTO g(rowid, a) VALUES (new.id + 1000, new.body);
            END;
            CREATE TRIGGER n2 AFTER DELETE ON notes BEGIN
              DELETE FROM f WHERE rowid = old.id + 1000;
            END;";
        database.execute_batch(schema).unwrap();
        database.execute_batch(extra).unwrap();
        let answer = |step: &String| {
            if step.starts_with("SELECT") {
                let row = database.query_row(step, [], |row| row.get::<_, Option<String>>(0));
                return format!("{row:?}");
            }
            format!("{:?}", database.execute_batch(step))
        };
        steps.iter().map(answer).collect()
    };
    // As long as a worker thread of the node: a circle ends here as it does there.
    let thread = std::thread::Builder::new().stack_size(2 << 20);
    let test = move || {
        let mut failed_statements = 0;
        for seed in 0..300 {
            let steps = random_transactions(seed);
            let plain = play(NOTHING, &steps);
            let guarded = play(SCHEMA, &steps);
            for (step, (plain, guarded)) in steps.iter().zip(plain.iter().zip(&guarded)) {
                assert_eq!(guarded, plain, "seed {seed}: {step}\n{steps:#?}");
                assert!(!plain.contains("malformed"), "seed {seed}: {step}: {plain}");
                failed_statements += usize::from(plain.contains("UNIQUE"));
            }
        }
        assert!(failed_statements > 300, "{failed_statements}");
    };
    thread.spawn(test).unwrap().join().unwrap();
}
