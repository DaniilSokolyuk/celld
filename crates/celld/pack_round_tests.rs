// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The node packs the writes of its cells for the followers in rounds. A cell whose large
//! transaction takes long to pack holds up no other one, and a cell that is stuck is refused
//! in its own time.

use super::*;

const LARGE: [&str; 2] = ["Room:large-a", "Room:large-b"];
const LONG: &str = "Room:long-wal";

/// A node whose writes this process confirms like a follower, and its registration.
async fn pair() -> (Node, Option<DurabilityRegistration>) {
    let node = Node::start(CELL).await;
    let bucket = node.directory.path().join("bucket.sqlite");
    let bucket = crate::bucket::Bucket::open_dev(&bucket).unwrap();
    let ownership = crate::ownership_store::BucketOwnership::new(
        bucket.clone(),
        bucket.clone(),
        "node".into(),
        String::new(),
    );
    let manager = crate::node_log::NodeLogManager::new(
        "node/generation",
        Arc::new(bucket),
        Arc::new(crate::node_log::OwnLog {
            ownership: Arc::new(ownership),
            nudge: Box::new(|| {}),
            write_lock: tokio::sync::Mutex::new(()),
        }),
        node.ltx.clone(),
        Arc::new(crate::peer_auth::PeerAuth::new([0; 32], "node").unwrap()),
        celld_logic::log_evict::EvictionPolicy::default(),
    );
    let registration = node.ltx.register_targets(RegisteredTargets {
        shipper: Arc::new(Shipped::default()),
        manager: Arc::new(manager),
    });
    (node, registration)
}

/// Another cell of the node, with a connection whose commits the node hears of.
async fn cell(node: &Node, cell: &str) -> (CellHandle, rusqlite::Connection) {
    activate(&node.ltx, cell, 1, true, false).await;
    let handle = node.ltx.cells.lock().unwrap()[&(cell.to_string(), 1)].clone();
    let connection = rusqlite::Connection::open(node.ltx.db_path(cell, 1)).unwrap();
    crate::commit_signal::watch(&connection, &handle.commits);
    connection.execute_batch("CREATE TABLE t (value)").unwrap();
    node.ltx.await_durable(cell, 1, 0).await.unwrap();
    (handle, connection)
}

fn ask(node: &Node, cell: &'static str) -> asyncrt::TaskHandle<anyhow::Result<()>> {
    let ltx = node.ltx.clone();
    asyncrt::spawn(async move { ltx.await_durable(cell, 1, 0).await.map(|_| ()) })
}

const WRITE_8_MB: &str = "INSERT INTO t VALUES (randomblob(8000000))";

/// A read holds the WAL of a cell, so it stays long. What the cell writes then is small all
/// the same: it goes with the round, also while two large ones are packed and leave no place
/// for a third.
#[test]
#[allow(clippy::await_holding_lock)] // This is what holds the packing up.
fn small_writes_behind_a_long_wal_wait_for_no_large_one() {
    run(async {
        let (node, _registration) = pair().await;
        let (_, long) = cell(&node, LONG).await;
        let reader = rusqlite::Connection::open(node.ltx.db_path(LONG, 1)).unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM t;").unwrap();
        long.execute_batch(WRITE_8_MB).unwrap();
        ask(&node, LONG).await.unwrap().unwrap();
        let wal = node.ltx.db_path(LONG, 1).display().to_string() + "-wal";
        assert!(std::fs::metadata(wal).unwrap().len() > 8_000_000);

        let large = [cell(&node, LARGE[0]).await, cell(&node, LARGE[1]).await];
        let packings = large
            .each_ref()
            .map(|(handle, _)| handle.replica.lock().unwrap());
        let mut proofs = Vec::new();
        for (name, (_, connection)) in LARGE.into_iter().zip(&large) {
            connection.execute_batch(WRITE_8_MB).unwrap();
            proofs.push(ask(&node, name));
        }
        asyncrt::sleep(Duration::from_millis(300)).await;
        for _ in 0..10 {
            long.execute_batch("INSERT INTO t VALUES (1)").unwrap();
            let proven = asyncrt::timeout(Duration::from_secs(5), ask(&node, LONG)).await;
            proven.expect("it waits for a large one").unwrap().unwrap();
        }
        drop(packings);
        for proof in proofs {
            let proven = asyncrt::timeout(Duration::from_secs(20), proof).await;
            proven.expect("no proof of a large one").unwrap().unwrap();
        }
    });
}

/// The time of a stop is its own. A cell whose packing hangs is given up after one budget,
/// whatever the others do meanwhile.
#[test]
#[allow(clippy::await_holding_lock)] // This is what holds the packing up.
fn a_stop_gives_a_cell_up_whose_packing_hangs() {
    run(async {
        let (node, _registration) = pair().await;
        let (handle, connection) = cell(&node, LARGE[0]).await;
        let packing = handle.replica.lock().unwrap();
        connection.execute_batch(WRITE_8_MB).unwrap();
        let began = asyncrt::mono_ms();
        let limit = Duration::from_secs(20);
        let proof = asyncrt::timeout(limit, node.ltx.handoff_wait(LARGE[0], 1)).await;
        let error = proof.expect("the stop waits on").unwrap_err();
        assert!(error.to_string().contains("timed out"), "{error:#}");
        let waited = asyncrt::mono_ms() - began;
        assert!((9_000..16_000).contains(&waited), "{waited}");
        drop(packing);
    });
}

/// Nothing leaves the node: there is no follower, and the bucket answers no upload. Each
/// write is refused in 10 to 15 seconds, also the one beside a large transaction that is
/// still packed.
#[test]
#[allow(clippy::await_holding_lock)] // This is what holds the packing up.
fn a_silent_bucket_refuses_a_small_write_beside_a_large_one() {
    run(async {
        let node = Node::start(CELL).await;
        let (handle, connection) = cell(&node, LARGE[0]).await;
        node.synced().await;
        let packing = handle.replica.lock().unwrap();
        connection.execute_batch(WRITE_8_MB).unwrap();
        let large = ask(&node, LARGE[0]);
        node.store.hold_l0.store(true, Ordering::SeqCst);
        node.sql("INSERT INTO t VALUES (1);");
        let began = asyncrt::mono_ms();
        let proof = asyncrt::timeout(Duration::from_secs(20), ask(&node, CELL)).await;
        proof.expect("it waits on").unwrap().unwrap_err();
        let waited = asyncrt::mono_ms() - began;
        assert!((9_000..16_000).contains(&waited), "{waited}");
        node.store.release.notify_one();
        drop(packing);
        let _ = asyncrt::timeout(Duration::from_secs(20), large).await;
    });
}
