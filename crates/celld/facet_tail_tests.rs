//! An activation folds the tails below its stream, because the root can leave
//! the node before a facet activates. These nodes have no log to fold from, so
//! an activation that needs a fold fails and names the stream.

use super::*;
use std::future::Future;

const ROOT: &str = "Room:a";

fn run(test: impl Future<Output = ()>) {
    asyncrt::unit_test_runtime().block_on(test);
}

fn node() -> (tempfile::TempDir, crate::ltx_replication::Replication) {
    let directory = tempfile::tempdir().unwrap();
    let bucket = crate::bucket::Bucket::open_dev(&directory.path().join("bucket")).unwrap();
    let watch = directory.path().join("node");
    let replication =
        crate::ltx_replication::Replication::start(bucket, &watch, None, String::new(), None);
    (directory, replication.unwrap())
}

async fn activate(ltx: &LtxRepl, cell: &str, epoch: u64) -> anyhow::Result<ActivationResult> {
    ltx.activate(ActivationOptions {
        cell,
        epoch,
        fresh: epoch == 1,
        took_over: false,
        resume_local: false,
        prior: None,
    })
    .await
}

/// Reset `stream` after the followers alone acknowledged its last write.
async fn leave_a_tail(ltx: &LtxRepl, stream: &str) {
    let path = activate(ltx, stream, 1).await.unwrap().path;
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("CREATE TABLE kept (value);")
        .unwrap();
    let handle = ltx.cells.lock().unwrap()[&(stream.to_string(), 1)].clone();
    let txid = {
        let mut replica = handle.replica.lock().unwrap();
        let db = replica.as_mut().unwrap().db_mut().unwrap();
        db.sync().unwrap();
        db.pos().unwrap().txid.0
    };
    handle.shipped_txid.store(txid, Ordering::SeqCst);
    ltx.discard(stream, 1);
    assert!(ltx.dirty_tails.lock().unwrap().contains_key(stream));
}

#[test]
fn an_activation_folds_the_tails_below_its_stream() {
    run(async {
        for facet in ["Room:a/child", "Room:a/child/grandchild"] {
            let (_directory, replication) = node();
            let ltx = replication.ltx();
            leave_a_tail(&ltx, facet).await;
            let opened = activate(&ltx, ROOT, 2).await.map(|_| ());
            let error = opened.expect_err("the root opened before the fold");
            assert!(error.to_string().starts_with(facet), "{error:#}");
            assert!(ltx.dirty_tails.lock().unwrap().contains_key(facet));
        }
    });
}

#[test]
fn a_local_snapshot_of_the_root_does_not_skip_the_fold() {
    run(async {
        let (_directory, replication) = node();
        let ltx = replication.ltx();
        let path = activate(&ltx, ROOT, 1).await.unwrap().path;
        rusqlite::Connection::open(path)
            .unwrap()
            .execute_batch("CREATE TABLE kept (value);")
            .unwrap();
        ltx.release(ROOT, 1).await.unwrap();
        leave_a_tail(&ltx, "Room:a/child").await;
        assert!(activate(&ltx, ROOT, 2).await.is_err());

        // The failed activation leaves the snapshot for the next one.
        ltx.dirty_tails.lock().unwrap().clear();
        assert!(activate(&ltx, ROOT, 2).await.unwrap().restored);
    });
}

#[test]
fn an_activation_ignores_deleted_facets_and_other_objects() {
    run(async {
        let (_directory, replication) = node();
        let ltx = replication.ltx();
        for stream in ["Room:a/child", "Room:a/child/grandchild", "Room:ab/child"] {
            leave_a_tail(&ltx, stream).await;
        }
        ltx.delete_streams("Room:a/child").await.unwrap();
        activate(&ltx, ROOT, 2).await.unwrap();
        assert!(activate(&ltx, "Room:ab", 2).await.is_err());
    });
}
