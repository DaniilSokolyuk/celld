// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A restore and epoch GC link a paged epoch only to the epoch it paged in,
//! not to a fenced owner's late upload that ends at the same txid.

use std::path::Path;
use std::time::Duration;

use celld::ltx_replication::Replication;
use celld::replication::ActivationOptions;
use rusqlite::{Connection, OpenFlags};

const CELL: &str = "Cell:one";

/// One node over the bucket in `database`, with its own local directory.
fn node(root: &Path, name: &str, database: &Path, paged: bool) -> Replication {
    let node = Replication::start(
        celld::dev::open_local_bucket(database).unwrap(),
        &root.join(name),
        None,
        "auto".into(),
        None,
    )
    .unwrap();
    node.ltx().set_paged_restore(paged);
    node
}

/// Activates `epoch` on `node`, commits to the row of that epoch, and leaves
/// the cell resident. Each row fills a page, so a restore that joins two
/// histories shows the writes of both.
async fn write(node: &Replication, epoch: u64) {
    let active = node
        .ltx()
        .activate(ActivationOptions {
            cell: CELL,
            epoch,
            fresh: epoch == 1,
            took_over: epoch > 1,
            resume_local: false,
            prior: None,
        })
        .await
        .unwrap();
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
    if epoch == 1 {
        db.execute_batch(
            "CREATE TABLE rows (id INTEGER PRIMARY KEY, written INTEGER, fill BLOB);
             INSERT INTO rows VALUES (1, 0, zeroblob(3000)), (2, 0, zeroblob(3000)),
               (3, 0, zeroblob(3000)), (4, 0, zeroblob(3000));",
        )
        .unwrap();
    }
    db.execute("UPDATE rows SET written = 1 WHERE id = ?1", [epoch])
        .unwrap();
}

async fn evict(node: &Replication, epoch: u64) {
    node.ltx().evict(CELL, epoch, false, None).await.unwrap();
}

/// The last txid of `epoch`'s objects, from their names.
fn last_txid(database: &Path, epoch: u64) -> u64 {
    let db = Connection::open(database).unwrap();
    let mut keys = db
        .prepare("SELECT key FROM objects WHERE key LIKE ?1")
        .unwrap();
    let keys = keys
        .query_map([format!("cells/{CELL}/ltx/e{epoch}/%")], |row| {
            row.get::<_, String>(0)
        })
        .unwrap();
    keys.map(|key| {
        let key = key.unwrap();
        let (_, max) = key.trim_end_matches(".ltx").rsplit_once('-').unwrap();
        u64::from_str_radix(max, 16).unwrap()
    })
    .max()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paged_epoch_keeps_the_epoch_it_paged_in() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    // Page a database of any size. This binary holds one test, so no other
    // test reads the environment.
    std::env::set_var("CELLD_LTX_PAGED_MIN_MB", "0");
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let bucket = root.join("bucket.sqlite3");
    let first = node(root, "first", &bucket, false);
    write(&first, 1).await;
    evict(&first, 1).await;

    // The owner of epoch 2 restores epoch 1 and commits, but its upload does
    // not arrive yet: it writes to a copy of the bucket.
    let delayed = root.join("delayed.sqlite3");
    Connection::open(&bucket)
        .unwrap()
        .execute("VACUUM INTO ?1", [delayed.to_str().unwrap()])
        .unwrap();
    let fenced = node(root, "fenced", &delayed, false);
    write(&fenced, 2).await;
    evict(&fenced, 2).await;

    // Epoch 3 finds epoch 2 empty, so it pages epoch 1 in and continues it.
    let paged = node(root, "paged", &bucket, true);
    write(&paged, 3).await;
    evict(&paged, 3).await;

    // The fenced upload arrives. It ends exactly at epoch 3's cut.
    Connection::open(&bucket)
        .unwrap()
        .execute_batch(&format!(
            "ATTACH '{}' AS delayed;
             INSERT INTO objects SELECT * FROM delayed.objects
             WHERE key LIKE 'cells/{CELL}/ltx/e2/%';",
            delayed.display()
        ))
        .unwrap();
    assert_eq!(last_txid(&bucket, 1), last_txid(&bucket, 2));

    assert_eq!(written(&paged).await, [1, 3]);

    // Epoch GC keeps the source: the next paged owner still needs it. No
    // restore reads the fenced epoch. The pass decides nothing until the owner's background fill completes.
    write(&paged, 4).await;
    let ltx = paged.ltx();
    let outcome = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let pass = ltx.gc_superseded_epochs(CELL, 4, 0, || async { Ok(true) });
            if let Some(outcome) = pass.await.unwrap() {
                return outcome;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("epoch GC decides once the fill completes");
    assert_eq!((outcome.retired_below, outcome.deleted), (1, vec![2]));
    evict(&paged, 4).await;
    assert_eq!(written(&paged).await, [1, 3, 4]);
}

/// The rows that a restore finds.
async fn written(node: &Replication) -> Vec<u64> {
    let restored = node.restore_snapshot(CELL).await.unwrap().unwrap();
    let database = Connection::open(restored.path()).unwrap();
    let sql = "SELECT id FROM rows WHERE written ORDER BY id";
    let mut rows = database.prepare(sql).unwrap();
    let rows = rows.query_map([], |row| row.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}
