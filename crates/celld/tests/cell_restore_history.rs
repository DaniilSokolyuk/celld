// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// Black-box tests, not node code, so the execution boundary's injected clock,
// filesystem and async rules do not apply to them.
#![allow(clippy::disallowed_methods)]

//! `celld cell restore` over the histories that a fleet leaves in the bucket:
//! the points that `celld cell history` finds, an epoch that paged its predecessor in, epoch
//! GC, and the late rows of a dead owner.

use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use celld::bucket::Bucket;
use celld::cell_file::{self, At};
use celld::cell_history::history;
use celld::cell_restore::{restore, Point};
use celld::ltx_repl::{scan_epochs, EpochGcOutcome};
use celld::ltx_replication::Replication;
use celld::replication::ActivationOptions;
use celld_ltx::client::object_store::ObjectStoreConfig;
use celld_ltx::ObjectStoreClient;
use rusqlite::{Connection, OpenFlags};

/// The library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    // Page a database of any size. Every test comes here first.
    std::env::set_var("CELLD_LTX_PAGED_MIN_MB", "0");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

const CELL: &str = "Cell:one";
const DAY_MS: u64 = 24 * 60 * 60 * 1000;

struct Fleet {
    root: tempfile::TempDir,
    bucket: Bucket,
}

impl Fleet {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bucket = celld::dev::open_local_bucket(&root.path().join("bucket.sqlite3")).unwrap();
        Self { root, bucket }
    }

    fn objects(&self) -> Connection {
        Connection::open(self.root.path().join("bucket.sqlite3")).unwrap()
    }

    /// A node with a disk of its own.
    fn node(&self, name: &str, paged: bool) -> Replication {
        let (bucket, disk) = (self.bucket.clone(), self.root.path().join(name));
        let node = Replication::start(bucket, &disk, None, "auto".into(), None).unwrap();
        node.ltx().set_paged_restore(paged);
        node
    }

    /// The record of a cell whose owner gave it up at `epoch`.
    async fn free(&self, epoch: u64) {
        let record = format!(r#"{{"node":"","epoch":{epoch}}}"#);
        let key = format!("cells/{CELL}/own.json");
        self.bucket.put(&key, record.into_bytes()).await.unwrap();
    }

    /// The epochs that have an object.
    fn epochs(&self) -> Vec<u64> {
        let mut epochs: Vec<u64> = (1..20)
            .filter(|epoch| !self.names(*epoch).is_empty())
            .collect();
        epochs.sort_unstable();
        epochs
    }

    /// The first and last transaction of each object of `epoch`.
    fn names(&self, epoch: u64) -> Vec<(u64, u64)> {
        let db = self.objects();
        let mut keys = db
            .prepare("SELECT key FROM objects WHERE key LIKE ?1 ORDER BY key")
            .unwrap();
        let keys = keys
            .query_map([format!("cells/{CELL}/ltx/e{epoch}/%")], |row| {
                row.get::<_, String>(0)
            })
            .unwrap();
        keys.map(|key| {
            let key = key.unwrap();
            let name = key.trim_end_matches(".ltx").rsplit('/').next().unwrap();
            let (min, max) = name.split_once('-').unwrap();
            let number = |text| u64::from_str_radix(text, 16).unwrap();
            (number(min), number(max))
        })
        .collect()
    }

    /// When the first object of an epoch came to the bucket.
    fn first_object_from(&self, epoch: u64) -> i64 {
        let sql = "SELECT min(modified_ms) FROM objects WHERE key LIKE ?1";
        let keys = format!("cells/{CELL}/ltx/e{epoch}/%");
        self.objects()
            .query_row(sql, [keys], |row| row.get(0))
            .unwrap()
    }

    /// Everything in the bucket is `ms` older than it was.
    fn age(&self, ms: u64) {
        self.objects()
            .execute("UPDATE objects SET modified_ms = modified_ms - ?1", [ms])
            .unwrap();
    }

    async fn rows(&self, node: &Replication) -> String {
        let restored = node.restore_snapshot(CELL).await.unwrap().unwrap();
        rows(&Connection::open(restored.path()).unwrap())
    }
}

fn rows(db: &Connection) -> String {
    let sql = "SELECT group_concat(word, ' ') FROM (SELECT word FROM said ORDER BY id)";
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// An activation, with the connection that its object writes through.
struct Active {
    epoch: u64,
    db: Connection,
    path: PathBuf,
}

async fn open(node: &Replication, epoch: u64) -> Active {
    let options = ActivationOptions {
        cell: CELL,
        epoch,
        fresh: epoch == 1,
        took_over: epoch > 1,
        resume_local: false,
        prior: None,
    };
    let active = node.ltx().activate(options).await.unwrap();
    assert_eq!(
        active.vfs.is_some(),
        node.ltx().paged_restore() && epoch > 1
    );
    let flags = OpenFlags::default();
    let db = match &active.vfs {
        Some(vfs) => Connection::open_with_flags_and_vfs(&active.path, flags, vfs.as_str()),
        None => Connection::open_with_flags(&active.path, flags),
    }
    .unwrap();
    db.execute_batch("CREATE TABLE IF NOT EXISTS said (id INTEGER PRIMARY KEY, word TEXT)")
        .unwrap();
    let path = active.path;
    Active { epoch, db, path }
}

impl Active {
    /// Commit a word, and wait until the bucket has it.
    async fn say(&self, node: &Replication, word: &str) {
        self.db
            .execute("INSERT INTO said (word) VALUES (?1)", [word])
            .unwrap();
        let ltx = node.ltx();
        ltx.await_durable(CELL, self.epoch, 0).await.unwrap();
    }

    async fn evict(self, node: &Replication) {
        drop(self.db);
        let evicted = node.ltx().evict(CELL, self.epoch, false, None).await;
        evicted.unwrap();
        assert!(!Path::new(&self.path).exists());
    }
}

/// One activation that says each of `words` and ends.
async fn visit(node: &Replication, epoch: u64, words: &[&str]) {
    let active = open(node, epoch).await;
    for word in words {
        active.say(node, word).await;
    }
    active.evict(node).await;
}

/// The pass of the owner of `epoch`, once it decides something.
async fn collect(node: &Replication, epoch: u64, grace_ms: u64) -> EpochGcOutcome {
    let ltx = node.ltx();
    let decided = async {
        loop {
            let pass = ltx.gc_superseded_epochs(CELL, epoch, grace_ms, || async { Ok(true) });
            if let Some(outcome) = pass.await.unwrap() {
                return outcome;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let limit = Duration::from_secs(30);
    tokio::time::timeout(limit, decided).await.unwrap()
}

fn now_ms() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.unwrap().as_millis() as i64
}

/// Each word is there at a time after it, and not at a time before it. That holds in each
/// epoch, in one that was opened without a write, and after restores.
#[test]
fn a_time_has_the_last_point_that_is_not_later() {
    RUNTIME.block_on(async {
        for paged in [false, true] {
            let fleet = Fleet::new();
            let node = fleet.node("node", paged);
            let pause = || tokio::time::sleep(Duration::from_millis(20));
            let begin = now_ms();
            pause().await;
            let (mut said, mut times) = (Vec::new(), Vec::new());
            for (epoch, words) in [(1, &["a", "b"][..]), (2, &[]), (3, &["c", "d", "e"])] {
                let active = open(&node, epoch).await;
                for word in words {
                    active.say(&node, word).await;
                    said.push(*word);
                    pause().await;
                    times.push((now_ms(), said.join(" ")));
                    pause().await;
                }
                active.evict(&node).await;
            }
            fleet.free(3).await;

            let answer = history(&fleet.bucket, CELL, Some(begin)).await.unwrap();
            assert_eq!(answer.point, None);
            let mut earlier = answer.earliest.point;
            for (at, words) in times.iter().chain(times.iter().rev()) {
                let found = history(&fleet.bucket, CELL, Some(*at)).await.unwrap();
                assert_eq!(found.earliest.point, answer.earliest.point);
                let found = found.point.unwrap();
                assert!(found.at_ms <= *at && found.bytes >= 4096, "{found:?}");
                let file = fleet.root.path().join("point.sqlite3");
                let written = cell_file::write(&fleet.bucket, CELL, At::Point(found.point), &file);
                assert_eq!(written.await.unwrap().bytes, found.bytes);
                assert_eq!(rows(&Connection::open(&file).unwrap()), *words);
                // It does not overwrite a file.
                let again = cell_file::write(&fleet.bucket, CELL, At::Point(found.point), &file);
                again.await.unwrap_err();
                std::fs::remove_file(&file).unwrap();
                let written = cell_file::write(&fleet.bucket, CELL, At::Time(*at), &file);
                assert_eq!(written.await.unwrap().point, found.point);
                std::fs::remove_file(&file).unwrap();
                restore(&fleet.bucket, CELL, found.point).await.unwrap();
                assert_eq!(fleet.rows(&node).await, *words, "paged: {paged}");
                let text = found.point.to_string();
                assert_eq!(text.parse::<Point>().unwrap(), found.point);
                if *at > times[0].0 && earlier < found.point {
                    assert!(earlier.to_string() < text, "{earlier} {text}");
                }
                earlier = found.point;
            }
            // The last point is that of the last restore, which is made now.
            let last = history(&fleet.bucket, CELL, None).await.unwrap();
            let last = last.point.unwrap();
            assert_eq!(last.point.epoch, 3 + 2 * times.len() as u64);
            assert!(last.at_ms > times.last().unwrap().0);
            let file = fleet.root.path().join("last.sqlite3");
            let written = cell_file::write(&fleet.bucket, CELL, At::Last, &file);
            assert_eq!(written.await.unwrap().point, last.point);
            let file = fleet.root.path().join("none.sqlite3");
            let early = cell_file::write(&fleet.bucket, CELL, At::Time(begin), &file);
            early.await.unwrap_err();
        }
    });
}

/// Each opening leaves a snapshot when it ends, and so a point. The state of each time is
/// still the one that it was, and the last write is not hidden behind them.
#[test]
fn a_hundred_openings_without_a_write_change_no_state() {
    RUNTIME.block_on(async {
        for paged in [false, true] {
            let fleet = Fleet::new();
            let node = fleet.node("node", paged);
            visit(&node, 1, &["a", "b"]).await;
            let before = history(&fleet.bucket, CELL, None).await.unwrap().point;
            tokio::time::sleep(Duration::from_millis(20)).await;
            let (mut times, written) = (Vec::new(), now_ms());
            for epoch in 2..=101 {
                let active = open(&node, epoch).await;
                assert_eq!(rows(&active.db), "a b");
                active.evict(&node).await;
                times.push(now_ms());
            }
            let then = history(&fleet.bucket, CELL, Some(written)).await.unwrap();
            assert_eq!(then.point, before, "paged: {paged}");
            for at in [written, times[0], times[49], times[99]] {
                let file = fleet.root.path().join("point.sqlite3");
                let written = cell_file::write(&fleet.bucket, CELL, At::Time(at), &file);
                written.await.unwrap();
                assert_eq!(rows(&Connection::open(&file).unwrap()), "a b");
                std::fs::remove_file(&file).unwrap();
            }
        }
    });
}

#[test]
fn what_is_no_bookmark_is_refused() {
    let point = Point { epoch: 2, txid: 17 };
    let text = "0000000000000002-0000000000000011";
    assert_eq!(point.to_string(), text);
    assert_eq!(text.parse::<Point>().unwrap(), point);
    let zero = "0000000000000000-0000000000000011";
    let long = "00000000000000002-0000000000000011";
    let signed = "+000000000000002-0000000000000011";
    for text in ["", "2-17", zero, long, signed, "0000000000000002"] {
        assert!(text.parse::<Point>().is_err(), "{text}");
    }
}

/// A database above the paging threshold: its epoch has no snapshot, and each
/// of its transactions needs the epoch that its marker names.
#[test]
fn a_point_inside_a_paged_epoch() {
    RUNTIME.block_on(async {
        let fleet = Fleet::new();
        let node = fleet.node("node", true);
        visit(&node, 1, &["a", "b"]).await;
        let cut = fleet.names(1).iter().map(|(_, max)| *max).max().unwrap();
        visit(&node, 2, &["c", "d"]).await;
        let names = fleet.names(2);
        assert!(names.iter().all(|(min, _)| *min > cut), "{names:?}");
        assert!(names.contains(&(cut + 1, cut + 2)), "{names:?}");
        fleet.free(2).await;

        // "c" is the first transaction after the marker, which came with it.
        let point = |txid| Point { epoch: 2, txid };
        let back = restore(&fleet.bucket, CELL, point(cut + 2)).await.unwrap();
        assert_eq!(fleet.rows(&node).await, "a b c");

        // The next owner pages the snapshot of the restore in, and goes on.
        let active = open(&node, 4).await;
        assert_eq!(rows(&active.db), "a b c");
        active.say(&node, "e").await;
        active.evict(&node).await;
        assert_eq!(fleet.rows(&node).await, "a b c e");
        fleet.free(4).await;
        restore(&fleet.bucket, CELL, back.before).await.unwrap();
        assert_eq!(fleet.rows(&node).await, "a b c d");
    });
}

/// A cell that nobody wrote for longer than the grace is restored. The epoch
/// from before is old, and it is superseded only now: it stays for the grace,
/// because a restore to it is what undoes the restore.
/// After many visits the last epochs, or the whole chain, become one object. Every
/// transaction inside it is still in the bucket on its own, and a point.
#[test]
fn a_point_inside_epochs_that_became_one_object() {
    RUNTIME.block_on(async {
        let fleet = Fleet::new();
        let node = fleet.node("a", true);
        visit(&node, 1, &["a1"]).await;
        for epoch in 2..=8 {
            visit(&node, epoch, &[&format!("a{epoch}"), &format!("b{epoch}")]).await;
        }
        let joined = || {
            let names = fleet.names(8);
            names.iter().any(|(min, _)| *min == 1)
        };
        for _ in 0..500 {
            if joined() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(joined(), "{:?}", fleet.names(8));
        // The object of many epochs hides no point of the epoch before it.
        let (marker, end) = *fleet.names(8).iter().find(|(min, _)| *min > 1).unwrap();
        let there = fleet.first_object_from(8);
        let first = history(&fleet.bucket, CELL, Some(there)).await.unwrap();
        let first = first.point.unwrap();
        assert_eq!((first.point.epoch, first.point.txid), (8, end));
        // The transaction is older than its object, so its own time counts.
        let found = history(&fleet.bucket, CELL, Some(first.at_ms - 1)).await;
        let found = found.unwrap().point.unwrap().point;
        assert_eq!((found.epoch, found.txid), (7, marker - 1));
        // The first row of the last visit, before the second one. The marker came with it.
        let first = end;
        fleet.free(8).await;
        let to = Point {
            epoch: 8,
            txid: first,
        };
        let back = restore(&fleet.bucket, CELL, to).await.unwrap();
        assert_eq!(back.now.epoch, 9);
        let rows = fleet.rows(&node).await;
        assert!(rows.ends_with("a7 b7 a8"), "{rows}");
    });
}

#[test]
fn epoch_gc_keeps_the_point_before_a_restore_for_the_grace() {
    RUNTIME.block_on(async {
        for paged in [false, true] {
            let fleet = Fleet::new();
            let node = fleet.node("node", paged);
            visit(&node, 1, &["a"]).await;
            visit(&node, 2, &["b"]).await;
            fleet.age(30 * DAY_MS);
            fleet.free(2).await;
            let first = Point {
                epoch: 1,
                txid: fleet.names(1)[0].1,
            };
            let back = restore(&fleet.bucket, CELL, first).await.unwrap();
            assert_eq!(back.now.epoch, 3);

            let active = open(&node, 4).await;
            active.say(&node, "c").await;
            let outcome = collect(&node, 4, DAY_MS).await;
            assert!(!outcome.deleted.contains(&2), "{outcome:?}");
            active.evict(&node).await;
            fleet.free(4).await;
            restore(&fleet.bucket, CELL, back.before).await.unwrap();
            assert_eq!(fleet.rows(&node).await, "a b", "paged: {paged}");

            // After the grace they go, and the cell needs none of them. Epoch 1
            // went before, unless epoch 2 paged it in and needs it.
            fleet.age(2 * DAY_MS);
            let active = open(&node, 6).await;
            active.say(&node, "d").await;
            let outcome = collect(&node, 6, DAY_MS).await;
            let first = if paged { 1 } else { 2 };
            let old: Vec<u64> = (first..=4).collect();
            assert_eq!(outcome.deleted, old, "paged: {paged}");
            active.evict(&node).await;
            assert_eq!(fleet.rows(&node).await, "a b d");
        }
    });
}

/// An object that cannot be read is no reason to call an earlier point the last one.
#[test]
fn an_object_that_cannot_be_read_is_an_error() {
    RUNTIME.block_on(async {
        let fleet = Fleet::new();
        let node = fleet.node("node", true);
        visit(&node, 1, &["a"]).await;
        visit(&node, 2, &["b"]).await;
        fleet.free(2).await;
        let last = history(&fleet.bucket, CELL, None).await.unwrap().point;
        let last = last.unwrap().point;
        assert_eq!(last.epoch, 2);
        // It names the epoch that this one went on from.
        let damage = "UPDATE objects SET body = zeroblob(length(body)) WHERE key = \
                      (SELECT min(key) FROM objects WHERE key LIKE ?1)";
        let first = format!("cells/{CELL}/ltx/e2/%");
        assert_eq!(fleet.objects().execute(damage, [first]).unwrap(), 1);
        let answer = history(&fleet.bucket, CELL, None).await;
        assert!(answer.is_err(), "{answer:?}");
        let error = restore(&fleet.bucket, CELL, last).await.unwrap_err();
        assert!(
            !format!("{error:#}").contains("has no transaction"),
            "{error:#}"
        );
    });
}

/// Epoch GC deletes from the oldest on, and can stop between two epochs. What goes on with
/// a deleted one is no point to go back to.
#[test]
fn the_history_begins_with_a_whole_database() {
    RUNTIME.block_on(async {
        let fleet = Fleet::new();
        let node = fleet.node("node", true);
        visit(&node, 1, &["a"]).await;
        visit(&node, 2, &["b", "c"]).await;
        fleet.free(2).await;
        let first = Point {
            epoch: 1,
            txid: fleet.names(1)[0].1,
        };
        let earliest = || async {
            let found = history(&fleet.bucket, CELL, None).await.unwrap();
            (found.earliest.point, found.point.unwrap().point)
        };
        let back = restore(&fleet.bucket, CELL, first).await.unwrap();
        assert_eq!(earliest().await, (first, back.now));
        let gone = format!("cells/{CELL}/ltx/e1/%");
        let deleted = fleet.objects();
        let deleted = deleted.execute("DELETE FROM objects WHERE key LIKE ?1", [gone]);
        assert!(deleted.unwrap() > 0 && !fleet.names(2).is_empty());
        assert_eq!(earliest().await, (back.now, back.now));
    });
}

/// The log of an owner that died is recovered after the restore. Its rows go
/// to the epoch they were written in, and nothing reads them there.
#[test]
fn late_rows_of_a_dead_owner_do_not_reach_a_restored_cell() {
    RUNTIME.block_on(async {
        for paged in [false, true] {
            let fleet = Fleet::new();
            let node = fleet.node("node", paged);
            visit(&node, 1, &["a", "b"]).await;
            let end = fleet.names(1).iter().map(|(_, max)| *max).max().unwrap();

            // The rows that only the log of the dead owner has: it wrote them
            // after the same start, in a bucket of its own.
            let other = Fleet::new();
            let dead = other.node("dead", false);
            visit(&dead, 1, &["a", "b", "late"]).await;
            let late: Vec<(u64, u64)> = other.names(1);
            let last = late.iter().map(|(_, max)| *max).max().unwrap();
            assert!(last > end && late.contains(&(last, last)), "{late:?}");
            let copy = |txid: u64| {
                let key = format!("cells/{CELL}/ltx/e1/%{txid:016x}-{txid:016x}.ltx");
                let sql = "SELECT body FROM objects WHERE key LIKE ?1";
                let row = |row: &rusqlite::Row| row.get::<_, Vec<u8>>(0);
                other.objects().query_row(sql, [key], row).unwrap()
            };

            fleet.free(1).await;
            let first = Point {
                epoch: 1,
                txid: fleet.names(1).iter().map(|(_, max)| *max).min().unwrap(),
            };
            let back = restore(&fleet.bucket, CELL, first).await.unwrap();
            let restored = fleet.rows(&node).await;
            for txid in end + 1..=last {
                let row = copy(txid);
                node.ltx()
                    .upload_raw_l0(CELL, 1, txid, txid, &row)
                    .await
                    .unwrap();
            }
            assert_eq!(fleet.rows(&node).await, restored);
            let active = open(&node, 3).await;
            assert_eq!(rows(&active.db), restored);
            active.say(&node, "c").await;
            active.evict(&node).await;
            assert_eq!(fleet.rows(&node).await, format!("{restored} c"));
            // The point before the restore is still what the command said.
            fleet.free(3).await;
            restore(&fleet.bucket, CELL, back.before).await.unwrap();
            assert_eq!(fleet.rows(&node).await, "a b", "paged: {paged}");
            assert_eq!(fleet.epochs(), [1, 2, 3, 4]);
        }
    });
}

/// A pass looks at a few of the oldest epochs. The one that supersedes them
/// can be past that bound, and the times are the same as without it.
#[test]
fn a_bounded_scan_finds_what_superseded_its_last_epoch() {
    RUNTIME.block_on(async {
        let fleet = Fleet::new();
        let (plain, paged) = (fleet.node("plain", false), fleet.node("paged", true));
        for (node, epoch) in [
            (&plain, 1),
            (&paged, 2),
            (&paged, 3),
            (&plain, 4),
            (&plain, 5),
        ] {
            visit(node, epoch, &["a"]).await;
            fleet.age(DAY_MS);
        }
        let scan = async |bound| {
            let client = |epoch| {
                let config = ObjectStoreConfig {
                    path: format!("cells/{CELL}/ltx/e{epoch}"),
                    ..Default::default()
                };
                ObjectStoreClient::with_store(config, fleet.bucket.store.clone())
            };
            let scan = scan_epochs(fleet.bucket.store.as_ref(), "", CELL, bound, None, client);
            let scan = scan.await.unwrap().unwrap();
            assert_eq!(scan.chain, [5]);
            scan.below
        };
        let all = scan(usize::MAX).await;
        assert_eq!(all.len(), 4);
        let at = |index: usize| all[index].listed.superseded_ms;
        assert_eq!(
            (at(0), at(1)),
            (at(2), at(2)),
            "epoch 4 supersedes 1, 2 and 3"
        );
        assert!(at(3) > at(2), "epoch 5 supersedes 4");
        for bound in 1..4 {
            assert_eq!(scan(bound).await, all[..bound]);
        }
    });
}
