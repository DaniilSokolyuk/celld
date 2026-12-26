// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Cases over a local bucket whose objects a test takes away and puts back.

use super::history::Gap;
use super::watch::{look_at_all, sweep, write_the_late, FORGET_MS};
use super::*;
use crate::test_s3::{Fault, S3};
use celld_ltx::TXID;
use std::sync::Arc;

const CELL: &str = "Room:one";

fn run<F: std::future::Future>(future: F) -> F::Output {
    crate::asyncrt::unit_test_runtime().block_on(future)
}

struct Store {
    _root: tempfile::TempDir,
    bucket: Arc<Bucket>,
    ownership: Arc<BucketOwnership>,
}

impl Store {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bucket = Bucket::open_dev(&root.path().join("bucket.sqlite")).unwrap();
        let ownership =
            BucketOwnership::new(bucket.clone(), bucket.clone(), "n1".into(), String::new());
        Self {
            _root: root,
            bucket: Arc::new(bucket),
            ownership: Arc::new(ownership),
        }
    }

    fn object(level: u8, epoch: u64, (min, max): (u64, u64)) -> String {
        format!("cells/{CELL}/ltx/e{epoch}/{level:04x}/{min:016x}-{max:016x}.ltx")
    }

    async fn write(&self, epoch: u64, ranges: &[(u64, u64)]) {
        self.write_at(0, epoch, ranges).await;
    }

    async fn write_at(&self, level: u8, epoch: u64, ranges: &[(u64, u64)]) {
        for (min, max) in ranges {
            let header = celld_ltx::ltx::Header {
                min_txid: TXID(*min),
                max_txid: TXID(*max),
                ..Default::default()
            };
            let key = Self::object(level, epoch, (*min, *max));
            self.bucket
                .put(&key, header.marshal().to_vec())
                .await
                .unwrap();
        }
    }

    async fn own(&self, cell: &str, node: &str, epoch: u64) {
        let record = format!(r#"{{"node":"{node}","epoch":{epoch}}}"#);
        let key = format!("cells/{cell}/own.json");
        self.bucket.put(&key, record.into_bytes()).await.unwrap();
    }

    async fn gap(&self) -> Option<Gap> {
        let history = History::read(&self.bucket, CELL).await.unwrap();
        history.gap().await.unwrap()
    }

    async fn cases(&self) -> Vec<Case> {
        page(&self.bucket, None, 1000, true).await.unwrap().losses
    }

    async fn open_cases(&self) -> Vec<(Kind, Option<Certainty>, Reason)> {
        let cases = page(&self.bucket, None, 1000, false).await.unwrap().losses;
        let mut cases: Vec<_> = cases
            .into_iter()
            .map(|case| (case.kind, case.row.certainty, case.reason))
            .collect();
        cases.sort_by_key(|case| format!("{case:?}"));
        cases
    }

    /// The cell does not open, and the watch looks at it.
    async fn fails(&self) {
        self.ownership.watch().failed(CELL);
        self.look().await;
    }

    async fn look(&self) {
        look_at_all(&self.ownership, &|_: &str| false, AFTER_MS).await;
    }

    async fn opens(&self) {
        self.ownership.watch().opened(CELL);
        self.look().await;
    }

    fn wait(&self, ms: u64) {
        let ahead = &self.ownership.watch().ahead_ms;
        ahead.fetch_add(ms, Ordering::Relaxed);
    }

    /// The same bucket for a node that starts now.
    fn next_node(self) -> Self {
        let bucket = (*self.bucket).clone();
        let next = BucketOwnership::new(bucket.clone(), bucket, "n2".into(), String::new());
        Store {
            ownership: Arc::new(next),
            ..self
        }
    }

    async fn compare(&self, ends: &[(&str, u64, u64)]) {
        let ends = ends
            .iter()
            .map(|(cell, epoch, last)| ((cell.to_string(), *epoch), *last));
        lost()
            .compare(&self.bucket, ends.collect(), "kept")
            .await
            .unwrap();
    }

    /// The open cases of [`lost`]: cell, certainty, from, to.
    async fn lost(&self) -> Vec<String> {
        let page = page(&self.bucket, None, 1000, false).await.unwrap();
        let mut cases: Vec<_> = page
            .losses
            .into_iter()
            .map(|Case { row, .. }| {
                let text = |point: Option<String>| {
                    let point = point.as_deref().and_then(point_of);
                    point.map_or("?".into(), |at| format!("{}.{}", at.epoch, at.txid))
                };
                let certainty = row.certainty.unwrap();
                let cell = row.cell.unwrap_or("-".into());
                format!("{cell} {certainty:?} {} {}", text(row.from), text(row.to))
            })
            .collect();
        cases.sort();
        cases
    }
}

/// How long a cell has to fail in these tests, and longer than any pause of the watch.
const AFTER_MS: u64 = 60_000;
const NEXT_LOOK_MS: u64 = 700_000;

fn at(epoch: u64, txid: u64) -> Point {
    Point { epoch, txid }
}

#[test]
fn a_gap_is_what_no_restore_can_cross() {
    run(async {
        let store = Store::new();
        assert_eq!(store.gap().await, None);
        store.write(1, &[(1, 1), (2, 2), (4, 4), (5, 5)]).await;
        let gap = Gap {
            from: Some(at(1, 2)),
            to: at(1, 5),
        };
        assert_eq!(store.gap().await, Some(gap));
        // A merged object has the same rows.
        store.write_at(1, 1, &[(1, 3)]).await;
        assert_eq!(store.gap().await, None);
    });
}

/// The next epoch goes on after the last transaction of the one before it.
#[test]
fn a_gap_can_lie_between_two_epochs() {
    run(async {
        let store = Store::new();
        store.write(1, &[(1, 3), (4, 4), (5, 5)]).await;
        store.write(2, &[(6, 6), (7, 7)]).await;
        assert_eq!(store.gap().await, None);
        for (last, from) in [((5, 5), 4), ((4, 4), 3)] {
            let key = Store::object(0, 1, last);
            store.bucket.delete(&key).await.unwrap();
            let gap = Gap {
                from: Some(at(1, from)),
                to: at(2, 7),
            };
            assert_eq!(store.gap().await, Some(gap));
        }
        store
            .bucket
            .delete(&Store::object(0, 1, (1, 3)))
            .await
            .unwrap();
        assert_eq!(store.gap().await.unwrap().from, None);
    });
}

const PROVEN: Option<Certainty> = Some(Certainty::Proven);

#[test]
fn an_object_that_is_put_back_ends_both_cases_of_its_cell() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n1", 3).await;
        store.write(3, &[(1, 1), (3, 3)]).await;
        for _ in 0..2 {
            for _ in 0..2 {
                store.fails().await;
                let both = [
                    (Kind::Loss, PROVEN, Reason::HistoryGap),
                    (Kind::Unavailable, None, Reason::HistoryGap),
                ];
                assert_eq!(store.open_cases().await, both);
            }
            store.wait(NEXT_LOOK_MS);
            store.look().await;
            assert_eq!(store.open_cases().await.len(), 2);
            store.write(3, &[(2, 2)]).await;
            store.wait(NEXT_LOOK_MS);
            store.look().await;
            assert_eq!(store.open_cases().await, []);
            // The same can happen again.
            let key = Store::object(0, 3, (2, 2));
            store.bucket.delete(&key).await.unwrap();
        }
        let loss = store.cases().await;
        let loss = loss.iter().find(|case| case.kind == Kind::Loss).unwrap();
        let row = &loss.row;
        assert_eq!(
            row.from.as_deref(),
            Some("0000000000000003-0000000000000001")
        );
        assert_eq!(row.to.as_deref(), Some("0000000000000003-0000000000000003"));
        assert_eq!((row.cell.as_deref(), &*loss.node), (Some(CELL), "n1"));
    });
}

/// A node that died has row 3 in a bundle, and nobody has put it under the cell yet. That
/// the cell does not open meanwhile does not mean that the row is lost.
#[test]
fn a_hole_is_no_loss_before_the_log_of_the_owner_is_recovered() {
    run(async {
        let store = Store::new();
        let lease = |state: &str| {
            format!(
                r#"{{"node":"n0","expires_ms":1,"addr":"n0:1","generation":"g1",
                    "log":{{"state":"{state}","epoch":1,"ensemble":["n1"],"tiered":0}}}}"#
            )
        };
        let put = async |state| {
            let key = "nodes/n0.json";
            let lease = lease(state).into_bytes();
            store.bucket.put(key, lease).await.unwrap();
        };
        put("open").await;
        store.own(CELL, "n0", 1).await;
        store.write(1, &[(1, 1), (2, 2), (4, 4)]).await;
        store.fails().await;
        assert_eq!(store.open_cases().await, []);
        // With the log sealed nobody brings it any more.
        put("sealed").await;
        store.wait(NEXT_LOOK_MS);
        store.fails().await;
        let both = [
            (Kind::Loss, PROVEN, Reason::HistoryGap),
            (Kind::Unavailable, None, Reason::HistoryGap),
        ];
        assert_eq!(store.open_cases().await, both);
    });
}

/// A restore to an earlier point opens the cell, and the rows stay lost.
#[test]
fn a_cell_that_opens_from_an_earlier_point_has_still_lost_its_rows() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n1", 1).await;
        store.write(1, &[(1, 1), (3, 3)]).await;
        store.fails().await;
        store.write_at(9, 2, &[(1, 4)]).await;
        store.opens().await;
        let left = [(Kind::Loss, PROVEN, Reason::HistoryGap)];
        assert_eq!(store.open_cases().await, left);
        assert!(store.ownership.watch().is_empty());
    });
}

#[test]
fn a_cell_without_an_owner_record_has_a_case_until_the_record_is_back() {
    run(async {
        let store = Store::new();
        store.write(1, &[(1, 1)]).await;
        store.fails().await;
        let missing = (Kind::Unavailable, None, Reason::OwnerRecordMissing);
        assert_eq!(store.open_cases().await, [missing]);

        // The node that wrote the case is gone.
        let store = store.next_node();
        sweep(&store.ownership).await.unwrap();
        store.look().await;
        assert_eq!(store.open_cases().await, [missing]);
        store.own(CELL, "", 1).await;
        store.wait(NEXT_LOOK_MS);
        store.look().await;
        assert_eq!(store.open_cases().await, []);
        assert!(store.ownership.watch().is_empty());
    });
}

const CLOSED: (Kind, Option<Certainty>, Reason) = (Kind::Unavailable, None, Reason::CannotOpen);

/// One failure is no case, for example one of the disk of the node.
#[test]
fn a_cell_that_does_not_open_is_a_case_only_when_it_lasts() {
    run(async {
        let store = Store::new();
        store.write(1, &[(1, 1)]).await;
        store.own(CELL, "n1", 1).await;
        store.fails().await;
        store.wait(AFTER_MS - 1_000);
        store.fails().await;
        assert_eq!(store.open_cases().await, []);
        store.opens().await;
        assert!(store.ownership.watch().is_empty());

        // It opened on another node meanwhile, and nothing of that came here.
        store.fails().await;
        store.wait(FORGET_MS);
        store.look().await;
        store.fails().await;
        assert_eq!(store.open_cases().await, []);

        store.wait(AFTER_MS);
        store.fails().await;
        assert_eq!(store.open_cases().await, [CLOSED]);
        store.opens().await;
        assert_eq!(store.open_cases().await, []);
    });
}

/// It opens while the watch writes its case.
#[test]
fn a_cell_that_opens_during_a_look_keeps_no_case() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n1", 1).await;
        store.write(1, &[(1, 1), (3, 3)]).await;
        store.ownership.watch().failed(CELL);
        let look = store.look();
        let mut look = std::pin::pin!(look);
        // The first poll takes the cell, and the rest of the look comes after it opened.
        assert!(futures_util::poll!(look.as_mut()).is_pending());
        store.ownership.watch().opened(CELL);
        look.await;
        store.look().await;
        let left = [(Kind::Loss, PROVEN, Reason::HistoryGap)];
        assert_eq!(store.open_cases().await, left);
        assert!(store.ownership.watch().is_empty());
    });
}

/// It opens on a node that did not write the case, and writes nothing.
#[test]
fn a_node_that_has_the_cell_open_ends_its_case() {
    run(async {
        let store = Store::new();
        store.write(1, &[(1, 1)]).await;
        store.own(CELL, "n1", 1).await;
        store.fails().await;
        store.wait(AFTER_MS);
        store.fails().await;
        assert_eq!(store.open_cases().await, [CLOSED]);
        let store = store.next_node();
        sweep(&store.ownership).await.unwrap();
        look_at_all(&store.ownership, &|cell: &str| cell == CELL, AFTER_MS).await;
        assert_eq!(store.open_cases().await, []);
    });
}

/// The header of the first object of an epoch says where it goes on, and cannot be read.
#[test]
fn a_history_that_cannot_be_read_is_a_case_too() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n1", 2).await;
        store.write(1, &[(1, 5)]).await;
        let key = Store::object(0, 2, (6, 6));
        store.bucket.put(&key, b"damaged".to_vec()).await.unwrap();
        store.fails().await;
        store.wait(AFTER_MS);
        store.fails().await;
        assert_eq!(store.open_cases().await, [CLOSED]);
    });
}

fn lost() -> Event {
    Event::log_epoch("n0/g1", 1, "n1")
}

/// Only the cells of the dead node can have lost rows of its log.
#[test]
fn a_lost_log_epoch_names_the_cells_of_its_node() {
    run(async {
        let store = Store::new();
        store.write(1, &[(1, 1), (2, 2)]).await;
        store.own(CELL, "n0", 1).await;
        store.own("Room:empty", "n0", 1).await;
        store.own("Room:other", "n2", 1).await;
        store.own("Room:free", "", 4).await;
        for _ in 0..2 {
            lost().name_all(&store.ownership).await;
            let named = ["Room:empty Possible ? ?", "Room:one Possible 1.2 ?"];
            assert_eq!(store.lost().await, named);
        }
        let cases = store.cases().await;
        assert!(
            cases.iter().all(|case| case.source == "n0/g1.e1"),
            "{cases:?}"
        );
        assert!(
            cases.iter().any(|case| case.row.from_ms.is_some()),
            "{cases:?}"
        );
        // All of them are one object.
        assert_eq!(store.bucket.list(PREFIX).await.unwrap().len(), 1);
    });
}

/// After the wait the cells can open. The record of one names its new owner then, which
/// can be the same node after a restart, and its history goes on.
#[test]
fn a_cell_that_opened_before_it_had_a_name_is_not_named_wrongly() {
    run(async {
        let store = Store::new();
        store.own("Room:taken", "n2", 2).await;
        store.own("Room:new", "n0", 1).await;
        store.own("Room:again", "n0", 3).await;
        let bucket = &store.bucket;
        let (earlier, later) = (now_ms() - 60_000, now_ms() + 60_000);
        assert!(!lost().name_cells(bucket, earlier).await.unwrap());
        assert_eq!(store.lost().await, [""; 0]);
        for cell in ["Room:taken", "Room:again"] {
            let key = format!("cells/{cell}/own.json");
            store.bucket.delete(&key).await.unwrap();
        }
        assert!(lost().name_cells(bucket, earlier).await.unwrap());
        assert_eq!(store.lost().await, [""; 0]);
        // The node had this one, and the bucket got its rows afterwards.
        store.write(1, &[(1, 1)]).await;
        let row = lost().row_at_the_end(bucket, CELL, earlier).await.unwrap();
        assert_eq!(row.from, None);
        assert!(lost().name_cells(bucket, later).await.unwrap());
        assert_eq!(store.lost().await, ["Room:new Possible ? ?"]);
    });
}

/// A damaged record costs only its own cell, and the loss stays open without it.
#[test]
fn names_go_on_until_a_pass_comes_to_its_end() {
    run(async {
        let store = Store::new();
        store.own("Room:a", "n0", 1).await;
        let damaged = "cells/Room:b/own.json";
        store.bucket.put(damaged, b"{".to_vec()).await.unwrap();
        store.own("Room:c", "n0", 1).await;
        lost().name_all(&store.ownership).await;
        let named = [
            "- Possible ? ?",
            "Room:a Possible ? ?",
            "Room:c Possible ? ?",
        ];
        assert_eq!(store.lost().await, named);
        assert!(write_the_late(&store.ownership).await);

        store.own("Room:b", "n0", 1).await;
        let later = now_ms() + 60_000;
        store.ownership.watch().later(lost(), Work::All, later);
        assert!(write_the_late(&store.ownership).await);
        let named = ["Room:a", "Room:b", "Room:c"].map(|cell| format!("{cell} Possible ? ?"));
        assert_eq!(store.lost().await, named);
    });
}

/// The follower comes back while the cells are still named: before the next pass, or in
/// the middle of it. It has every row, so no cell gets a case that nobody would close.
#[test]
fn no_cell_is_named_once_a_whole_follower_was_compared() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n0", 1).await;
        store.own("Room:two", "n0", 1).await;
        store.write(1, &[(1, 1), (2, 2)]).await;
        let bucket = &store.bucket;
        lost().set_unnamed(bucket, true).await.unwrap();
        lost().put(bucket, vec![lost().row(CELL)]).await.unwrap();
        let later = now_ms() + 60_000;
        store.ownership.watch().later(lost(), Work::All, later);
        store.compare(&[(CELL, 1, 4)]).await;
        lost().resolve_the_rest(bucket).await.unwrap();
        assert!(write_the_late(&store.ownership).await);
        lost().name_all(&store.ownership).await;
        assert_eq!(store.lost().await, ["Room:one Proven 1.2 1.4"]);

        // The pass has begun, and waits for the list of the cells.
        let s3 = S3::serve().await;
        let bucket = s3.open();
        let owner = br#"{"node":"n0","epoch":1}"#.to_vec();
        bucket.put("cells/Room:two/own.json", owner).await.unwrap();
        lost().set_unnamed(&bucket, true).await.unwrap();
        s3.misbehave(|call| match call.op == "LIST" && call.key == "cells/" {
            true => Fault::Hold,
            false => Fault::None,
        });
        s3.take_calls();
        let comes_back = async {
            while !s3.take_calls().iter().any(|call| call.key == "cells/") {
                crate::asyncrt::sleep(Duration::from_millis(1)).await;
            }
            lost().resolve_the_rest(&bucket).await.unwrap();
            s3.behave();
        };
        let event = lost();
        let named = event.name_cells(&bucket, later);
        let (named, ()) = tokio::join!(named, comes_back);
        assert!(named.unwrap());
        event.set_unnamed(&bucket, false).await.unwrap();
        let open = page(&bucket, None, 10, false).await.unwrap().losses;
        assert!(open.is_empty(), "{open:?}");
    });
}

/// The rights of the bucket leave out these objects. The recovery of the node goes on, and
/// the cases come when the store takes them.
#[test]
fn a_store_that_refuses_the_cases_keeps_no_cell_closed() {
    run(async {
        let s3 = S3::serve().await;
        let bucket = s3.open();
        let ownership = BucketOwnership::new(bucket.clone(), bucket, "n1".into(), String::new());
        let bucket = ownership.bucket_ref();
        let owner = br#"{"node":"n0","epoch":1}"#.to_vec();
        bucket.put("cells/Room:one/own.json", owner).await.unwrap();
        s3.misbehave(
            |call| match call.is_class_a() && call.key.starts_with(PREFIX) {
                true => Fault::Refuse,
                false => Fault::None,
            },
        );
        let lacking = Event::loss(Reason::RowsBehindAGap, "n0/g1.e2".into(), "n1");
        let (gone, folded) = (lost(), Event::log_epoch("n0/g1", 3, "n1"));
        let row = lacking.lacking(("Room:one", 1), (2, 5), Certainty::Proven, None);
        // Each of them returns, and has no error to give.
        tokio::join!(
            gone.name_all(&ownership),
            folded.name_some(&ownership, ["Room:two"].into_iter()),
            lacking.lacks(&ownership, vec![row]),
        );
        assert_eq!(s3.keys(PREFIX), [""; 0]);
        s3.behave();
        // The record is older than the moment at which the cells could open.
        for (_, _, opened_ms) in ownership.watch().late.lock().unwrap().iter_mut() {
            *opened_ms += 60_000;
        }
        assert!(write_the_late(&ownership).await);
        let cases = page(bucket, None, 10, false).await.unwrap().losses;
        let mut cells: Vec<_> = cases.iter().map(|case| case.row.cell.as_deref()).collect();
        cells.sort();
        assert_eq!(
            cells,
            [Some("Room:one"), Some("Room:one"), Some("Room:two")]
        );
    });
}

/// A recovery writes a case for each cell with a gap, one after the other. A store that
/// does not answer costs it one wait and not one for each of them.
#[test]
fn a_recovery_waits_once_for_a_store_that_does_not_answer() {
    run(async {
        let s3 = S3::serve().await;
        let bucket = s3.open();
        let ownership = BucketOwnership::new(bucket.clone(), bucket, "n1".into(), String::new());
        s3.misbehave(|call| match call.key.starts_with(PREFIX) {
            true => Fault::Hold,
            false => Fault::None,
        });
        let event = Event::loss(Reason::RowsBehindAGap, "n0/g1.e2".into(), "n1");
        let began = crate::asyncrt::mono_ms();
        for cell in 0..20 {
            let cell = format!("Room:{cell:02}");
            let row = event.lacking((&cell, 1), (2, 5), Certainty::Proven, None);
            event.lacks(&ownership, vec![row]).await;
        }
        event.end(&ownership).await;
        let took = crate::asyncrt::mono_ms() - began;
        assert!((4_000..9_000).contains(&took), "{took} ms");
        let last = ownership.watch().late.lock().unwrap().last().cloned();
        assert!(matches!(last, Some((_, Work::End, _))), "{last:?}");

        s3.behave();
        assert!(write_the_late(&ownership).await);
        let bucket = ownership.bucket_ref();
        let cases = page(bucket, None, 100, false).await.unwrap().losses;
        assert_eq!(cases.len(), 20);
        assert!(!ownership.watch().is_late());
    });
}

/// For a node with very many cells, the pass must not read the objects before again.
#[test]
fn naming_costs_one_get_and_one_put_for_a_thousand_cells() {
    run(async {
        let s3 = S3::serve().await;
        let bucket = s3.open();
        let pages = 10;
        for cell in 0..pages * PAGE {
            let key = format!("cells/Room:{cell:05}/own.json");
            let owner = br#"{"node":"n0","epoch":1}"#.to_vec();
            bucket.put(&key, owner).await.unwrap();
        }
        let later = now_ms() + 60_000;
        for pass in 0..2 {
            s3.take_calls();
            assert!(lost().name_cells(&bucket, later).await.unwrap());
            let calls = s3.take_calls();
            let count = |op: &str| {
                let of_cases = calls.iter().filter(|call| call.key.starts_with(PREFIX));
                of_cases.filter(|call| call.op == op).count()
            };
            // The first and the last look are at whether a follower came back.
            assert!(count("GET") <= pages + 2, "{pass}: {}", count("GET"));
            let writes = if pass == 0 { pages } else { 0 };
            assert_eq!(count("CAS"), writes, "{pass}");
        }
        let (mut after, mut found) = (None, 0);
        loop {
            let page = page(&bucket, after.as_deref(), PAGE, false).await.unwrap();
            found += page.losses.len();
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(found, pages * PAGE);
    });
}

#[test]
fn a_case_learns_and_forgets_nothing() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n0", 1).await;
        store.write(1, &[(1, 1), (2, 2)]).await;
        lost().name_all(&store.ownership).await;
        // The bucket has what the follower has.
        store.compare(&[(CELL, 1, 2)]).await;
        assert_eq!(store.lost().await, ["Room:one Possible 1.2 ?"]);
        for last in [4, 5, 3] {
            store.compare(&[(CELL, 1, last)]).await;
        }
        lost().resolve_the_rest(&store.bucket).await.unwrap();
        lost().name_all(&store.ownership).await;
        assert_eq!(store.lost().await, ["Room:one Proven 1.2 1.5"]);
        assert_eq!(store.cases().await[0].row.kept.as_deref(), Some("kept"));
    });
}

/// Epoch GC has deleted the epoch by the time the follower comes back.
#[test]
fn rows_of_an_epoch_that_is_gone_are_not_lost() {
    run(async {
        let store = Store::new();
        store.own(CELL, "n0", 2).await;
        store.write(2, &[(1, 9)]).await;
        lost().name_all(&store.ownership).await;
        store
            .bucket
            .delete(&Store::object(0, 2, (1, 9)))
            .await
            .unwrap();
        store.compare(&[(CELL, 1, 7), (CELL, 2, 9)]).await;
        assert_eq!(store.lost().await, ["Room:one Possible 2.9 ?"]);
        store.compare(&[(CELL, 2, 11)]).await;
        assert_eq!(store.lost().await, ["Room:one Proven 2.9 2.11"]);
    });
}

/// A leader that lives gave up the log epoch for one cell. The others are open, and the
/// layout of a cell in the bucket is behind their rows.
#[test]
fn rows_of_a_cell_that_lost_nothing_prove_nothing() {
    run(async {
        let store = Store::new();
        let folded = ["Room:folded"].into_iter();
        lost().name_some(&store.ownership, folded).await;
        store.compare(&[(CELL, 1, 9)]).await;
        assert_eq!(store.lost().await, ["Room:folded Possible ? ?"]);
        lost().resolve_the_rest(&store.bucket).await.unwrap();
        assert_eq!(store.lost().await, [""; 0]);
        assert_eq!(store.cases().await.len(), 1);
    });
}

fn rows(cells: std::ops::Range<usize>) -> Vec<Row> {
    cells
        .map(|cell| lost().row(&format!("Room:{cell}")))
        .collect()
}

#[test]
fn many_cells_go_on_in_the_next_object_and_no_page_loses_one() {
    run(async {
        let store = Store::new();
        lost().put(&store.bucket, rows(0..ROWS - 1)).await.unwrap();
        // Some of these have a row already.
        lost().put(&store.bucket, rows(10..ROWS + 5)).await.unwrap();
        assert_eq!(store.bucket.list(PREFIX).await.unwrap().len(), 2);
        let (mut after, mut ids) = (None, BTreeSet::new());
        loop {
            let page = page(&store.bucket, after.as_deref(), 300, false)
                .await
                .unwrap();
            assert!(page.losses.len() <= 300);
            for case in page.losses {
                assert!(ids.insert(case.id));
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(ids.len(), ROWS + 5);
        lost().resolve_the_rest(&store.bucket).await.unwrap();
        assert_eq!(store.lost().await, [""; 0]);
    });
}

/// One damaged object hides no other case, and stops no node that has to write one.
#[test]
fn a_damaged_object_is_skipped_and_replaced() {
    run(async {
        let store = Store::new();
        lost().put(&store.bucket, rows(0..1)).await.unwrap();
        let other = Event::log_epoch("n0/g1", 2, "n1");
        let damaged = other.key(0);
        store.bucket.put(&damaged, b"{".to_vec()).await.unwrap();
        assert_eq!(store.lost().await, ["Room:0 Possible ? ?"]);
        sweep(&store.ownership).await.unwrap();
        other.put(&store.bucket, rows(1..2)).await.unwrap();
        assert_eq!(store.lost().await.len(), 2);
    });
}

#[test]
fn a_sweep_deletes_only_old_cases_that_are_resolved() {
    run(async {
        let store = Store::new();
        let old = now_ms() - 8 * 86_400_000;
        for (epoch, resolved) in [
            (1, vec![None]),
            (2, vec![Some(old); 2]),
            (3, vec![Some(old), None]),
        ] {
            let event = Event::log_epoch("n0/g1", epoch, "n1");
            let mut rows = rows(0..resolved.len());
            for (row, resolved_ms) in rows.iter_mut().zip(resolved) {
                (row.resolved, row.resolved_ms) = (resolved_ms.is_some(), resolved_ms);
            }
            let object = Stored {
                time_ms: old,
                rows,
                ..event.object()
            };
            let body = serde_json::to_vec(&object).unwrap();
            store.bucket.put(&event.key(0), body).await.unwrap();
        }
        sweep(&store.ownership).await.unwrap();
        let left: BTreeSet<_> = store
            .cases()
            .await
            .into_iter()
            .map(|case| case.source)
            .collect();
        assert_eq!(left, BTreeSet::from(["n0/g1.e1".into(), "n0/g1.e3".into()]));
    });
}
