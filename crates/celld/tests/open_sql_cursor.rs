// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An object that has not read a cursor of `sql.exec()` to its end can write.

mod support;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"cursor", "main":"index.js", "no_bundle":true, "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const opens = {
  break: (cursor) => { for (const row of cursor) break; },
  next: (cursor) => { cursor.next(); },
  one: (cursor) => { try { cursor.one(); } catch {} },
  raw: (cursor) => { for (const row of cursor.raw()) break; },
  hold: (cursor, room) => { room.cursor = cursor; cursor.next(); },
};
export class Room extends DurableObject {
  write(size) { this.ctx.storage.sql.exec("INSERT INTO big (value) VALUES (randomblob(?))", size); }
  alarm() { this.write(1); }
  async fetch(request) {
    const { storage } = this.ctx;
    const { sql } = storage;
    const [, how, what] = new URL(request.url).pathname.split("/");
    const answer = async () => {
      if (what === "open") {
        sql.exec("CREATE TABLE small (n INTEGER PRIMARY KEY); INSERT INTO small VALUES (1), (2), (3)");
        sql.exec("CREATE TABLE big (n INTEGER PRIMARY KEY, value BLOB)");
        opens[how](sql.exec("SELECT n FROM small ORDER BY n"), this);
      } else if (what === "write") {
        this.write(1_000_000);
      } else if (what === "keep") {
        this.cursor = sql.exec("SELECT n FROM small ORDER BY n");
        this.cursor.next();
      } else if (what === "kept") {
        return String(this.cursor !== undefined);
      } else if (what === "row") {
        this.write(1);
      } else if (what === "await") {
        // The writes go out while this event has a cursor open.
        const cursor = sql.exec("SELECT n FROM small ORDER BY n");
        const seen = [cursor.next().value.n];
        for (let i = 0; i < 4; i++) {
          this.write(1_000_000);
          await storage.sync();
        }
        for (const { n } of cursor) seen.push(n);
        return seen.join();
      } else if (what === "alarm") {
        await storage.setAlarm(Date.now());
      } else if (what === "rest") {
        return this.cursor.toArray().map(({ n }) => n).join();
      } else if (what === "closed") {
        const cursor = sql.exec("SELECT n FROM small ORDER BY n");
        const first = cursor.next().value.n;
        cursor.close();
        return JSON.stringify([first, cursor.next().done, cursor.toArray()]);
      } else if (what === "again") {
        // As in workerd, a loop that was left can go on.
        const cursor = sql.exec("SELECT n FROM small ORDER BY n");
        for (const row of cursor) break;
        return cursor.toArray().map(({ n }) => n).join();
      } else if (what === "same") {
        // As in workerd, a cursor meets the rows that its own object adds behind it.
        sql.exec("CREATE TABLE same (n INTEGER PRIMARY KEY); INSERT INTO same VALUES (1), (2)");
        const seen = [];
        for (const { n } of sql.exec("SELECT n FROM same ORDER BY n")) {
          seen.push(n);
          if (n < 5) sql.exec("INSERT OR IGNORE INTO same VALUES (?)", n + 2);
        }
        return seen.join();
      } else if (what === "transactions") {
        const open = () => { const cursor = sql.exec("SELECT n FROM small ORDER BY n"); cursor.next(); return cursor; };
        const before = open();
        storage.transactionSync(() => { this.write(1_000_000); this.inside = open(); });
        await storage.sync();
        await storage.transaction(async () => { this.write(1_000_000); });
        try { storage.transactionSync(() => { this.write(1); throw new Error("undone"); }); } catch {}
        await storage.sync();
        this.write(1_000_000);
        return [before, this.inside].map((cursor) => cursor.toArray().map(({ n }) => n).join()).join("|");
      } else if (what === "delete-all") {
        this.cursor = sql.exec("SELECT n FROM small ORDER BY n");
        this.cursor.next();
        await storage.deleteAll();
        let after;
        try { after = this.cursor.toArray().length > 1 ? "it read on" : "ended"; } catch { after = "ended"; }
        sql.exec("CREATE TABLE small (n INTEGER PRIMARY KEY)");
        return after;
      } else if (what === "count") {
        return String(sql.exec("SELECT count(*) AS n FROM big").one().n);
      }
      return "ok";
    };
    try { return new Response(await answer()); }
    catch (error) { return new Response(`error: ${error.message}`); }
  }
}
export default {
  fetch(request, { ROOM }) { return ROOM.getByName(new URL(request.url).pathname.split("/")[1]).fetch(request); },
};
"#;

/// The node commits to a table of its own when it ends the WAL of an object, here at each
/// write. An object with an open cursor was behind that commit, and every later write of
/// it failed with "database is locked".
#[tokio::test]
async fn an_open_cursor_stops_no_write() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let ways = ["break", "next", "one", "raw", "hold"];
    let mut wrong = Vec::new();
    for how in ways {
        let mut expect = async |what: &str, expected: &str| {
            let (_, answer) = dev.get(&format!("/{how}/{what}")).await;
            if answer != expected {
                wrong.push(format!("{how}, {what}: {answer}"));
            }
        };
        expect("open", "ok").await;
        for _ in 0..6 {
            expect("write", "ok").await;
        }
        expect("alarm", "ok").await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        expect("count", "7").await;
        if how == "hold" {
            expect("rest", "2,3").await;
        }
        expect("await", "1,2,3").await;
        expect("again", "2,3").await;
        expect("closed", "[1,true,[]]").await;
        expect("same", "1,2,3,4,5,6").await;
        expect("transactions", "2,3|2,3").await;
        expect("write", "ok").await;
        expect("count", "15").await;
        // `hold` has read its cursor to the end, so its WAL begins anew.
        for _ in 0..3 {
            expect("row", "ok").await;
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    let wals = wals_of(dev.project.path());
    assert!(wals.len() >= ways.len(), "{wals:?}");
    // The `next`, `one` and `raw` cursors end when the garbage is collected.
    let held = wals.iter().filter(|bytes| **bytes > 5 << 20).count();
    eprintln!("the files of the WALs: {wals:?}");
    assert!(held < ways.len(), "{wals:?}");
    assert_eq!(wrong, [""; 0], "{}", dev.log());

    // What was confirmed beside the cursors is there after a crash.
    let dev = dev.kill_and_start_again(&[]).await;
    for how in ways {
        let count = dev.get(&format!("/{how}/count")).await;
        assert_eq!(count, (200, "18".into()), "{how}");
        let deleted = dev.get(&format!("/{how}/delete-all")).await;
        assert_eq!(deleted, (200, "ended".into()), "{how}");
    }
}

/// An object leaves memory, and the node stops in good order, while it has a cursor open.
#[tokio::test]
async fn an_object_leaves_with_an_open_cursor() {
    let idle = [("CELLD_IDLE_EVICT_S", "1")];
    let dev = Dev::start(CONFIG, WORKER, &idle).await;
    let expect = async |dev: &Dev, what: &str, expected: &str| {
        let answer = dev.get(&format!("/hold/{what}")).await;
        assert_eq!(answer, (200, expected.into()), "{what}\n{}", dev.log());
    };
    expect(&dev, "open", "ok").await;
    for _ in 0..3 {
        expect(&dev, "write", "ok").await;
    }
    expect(&dev, "kept", "true").await;
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    expect(&dev, "kept", "false").await;
    expect(&dev, "count", "3").await;

    expect(&dev, "keep", "ok").await;
    expect(&dev, "write", "ok").await;
    expect(&dev, "write", "ok").await;
    let dev = Dev::start_in(dev.stop(), &idle).await;
    expect(&dev, "count", "5").await;
    expect(&dev, "write", "ok").await;
}

/// The sizes of the WAL files below `directory`.
fn wals_of(directory: &std::path::Path) -> Vec<u64> {
    let mut sizes = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            sizes.extend(wals_of(&path));
        } else if path.to_string_lossy().ends_with("-wal") {
            sizes.extend(entry.metadata().map(|data| data.len()));
        }
    }
    sizes
}
