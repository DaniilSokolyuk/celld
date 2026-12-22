// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A fold into L1 deletes the local L0 files that it covers, and never one
//! that a capture, a drain, a handoff or a reload still reads.

#![allow(clippy::disallowed_methods)]

use super::*;
use celld_ltx::object_store::{self, memory::InMemory, path::Path as ObjPath};
use futures_util::stream::BoxStream;
use std::future::Future;

const CELL: &str = "Room:a";

fn run(test: impl Future<Output = ()>) {
    asyncrt::unit_test_runtime().block_on(test);
}

/// A bucket that can refuse every L1 object, or hold one L0 upload.
#[derive(Debug, Default)]
struct Store {
    inner: InMemory,
    refuse_l1: AtomicBool,
    hold_l0: AtomicBool,
    held: Notify,
    release: Notify,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("test store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let key = location.to_string();
        if key.contains("/0001/") && self.refuse_l1.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "refused".into(),
            });
        }
        if key.contains("/0000/") && self.hold_l0.swap(false, Ordering::SeqCst) {
            self.held.notify_one();
            self.release.notified().await;
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// One resident cell. The background loops run, but no ticket is ever taken
/// and the fold threshold is out of reach, so only the test captures and folds.
struct Node {
    directory: tempfile::TempDir,
    store: Arc<Store>,
    ltx: Arc<LtxRepl>,
    cell: String,
}

fn start(watch: &Path, store: Arc<Store>) -> LtxRepl {
    LtxRepl::assemble(
        watch,
        store,
        TimestampMetadataKey::default(),
        "test".into(),
        String::new(),
        None,
        "auto".into(),
        None,
        Some(CompactionConfig {
            min_txids: u64::MAX,
            min_bytes: u64::MAX,
            concurrency: 1,
        }),
        // Under a shipper the sync loop leaves a cell alone this long.
        3_600_000,
        production_ltx_host(),
        None,
        DEFAULT_DURABILITY_TIMEOUT_SECS * 1_000,
        LtxConfig::from_lookup(|_| Ok(None)),
    )
}

async fn activate(ltx: &LtxRepl, cell: &str, epoch: u64, fresh: bool, resume_local: bool) {
    ltx.activate(ActivationOptions {
        cell,
        epoch,
        fresh,
        took_over: !fresh && !resume_local,
        resume_local,
        prior: None,
    })
    .await
    .unwrap();
}

impl Node {
    async fn start(cell: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::default());
        let ltx = Arc::new(start(&directory.path().join("node"), store.clone()));
        activate(&ltx, cell, 1, true, false).await;
        let node = Self {
            directory,
            store,
            ltx,
            cell: cell.into(),
        };
        node.sql("CREATE TABLE t (value INTEGER);");
        node.capture();
        node
    }

    fn sql(&self, sql: &str) {
        let connection = rusqlite::Connection::open(self.ltx.db_path(&self.cell, 1)).unwrap();
        connection.busy_timeout(Duration::from_secs(10)).unwrap();
        connection.execute_batch(sql).unwrap();
    }

    fn handle(&self) -> CellHandle {
        self.ltx.cells.lock().unwrap()[&(self.cell.clone(), 1)].clone()
    }

    /// One capture, as the ship and bundle loops make it. Returns its position.
    fn capture(&self) -> u64 {
        let handle = self.handle();
        let mut replica = handle.replica.lock().unwrap();
        let db = managed_db_mut(&mut replica).unwrap();
        db.sync().unwrap();
        db.pos().unwrap().txid.0
    }

    /// Commit and capture each value as its own transaction.
    fn write(&self, values: std::ops::RangeInclusive<i64>) -> u64 {
        values.fold(0, |_, value| {
            self.sql(&format!("INSERT INTO t VALUES ({value});"));
            self.capture()
        })
    }

    async fn synced(&self) {
        let synced = self
            .ltx
            .sync_wait(&self.cell, 1, Duration::from_secs(10))
            .await;
        assert!(matches!(synced, SyncWait::Durable));
    }

    /// Put captured rows where a fold finds them without moving the replica's
    /// position, as a bundle flush does.
    async fn tiered(&self, txids: std::ops::RangeInclusive<u64>) {
        let handle = self.handle();
        for txid in txids {
            let bytes = {
                let mut replica = handle.replica.lock().unwrap();
                let db = managed_db_mut(&mut replica).unwrap();
                db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap()
            };
            handle
                .client
                .write_ltx_file(0, TXID(txid), TXID(txid), &bytes)
                .await
                .unwrap();
        }
    }

    fn credit(&self, durable: u64) {
        self.handle()
            .durable_txid
            .fetch_max(durable, Ordering::SeqCst);
    }

    async fn fold(&self) -> CompactionOutcome {
        compact_cell(self.handle(), asyncrt::mono_ms(), "test", true, None).await
    }

    fn local(&self) -> Vec<u64> {
        let meta = Db::meta_path_for_path(self.ltx.db_path(&self.cell, 1));
        let entries = std::fs::read_dir(celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0));
        let mut txids: Vec<u64> = entries
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name();
                let parsed = celld_ltx::ltx::parse_filename(&name.to_string_lossy());
                parsed.ok().map(|(_, max)| max.0)
            })
            .collect();
        txids.sort_unstable();
        txids
    }

    /// Evict without a snapshot, so the handoff reads the local L0 chain, and
    /// restore on another node, which has only the bucket.
    async fn hand_off(&self) -> Vec<i64> {
        self.ltx.snapshot_budget_bytes.store(1, Ordering::Relaxed);
        let artifact = self.ltx.evict(&self.cell, 1, false, None).await.unwrap();
        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        let successor = start(&self.directory.path().join("successor"), self.store.clone());
        activate(&successor, &self.cell, 2, false, false).await;
        let connection = rusqlite::Connection::open(successor.db_path(&self.cell, 2)).unwrap();
        let mut rows = connection
            .prepare("SELECT value FROM t ORDER BY value")
            .unwrap();
        let rows = rows.query_map([], |row| row.get(0)).unwrap();
        rows.map(Result::unwrap).collect()
    }
}

fn values(through: i64) -> Vec<i64> {
    (1..=through).collect()
}

#[test]
fn a_fold_deletes_what_it_covers_and_the_cell_goes_on() {
    run(async {
        let node = Node::start(CELL).await;
        // More files than one batch deletes.
        let top = node.write(1..=300);
        node.synced().await;
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        assert_eq!(node.local(), [top]);

        node.write(301..=303);
        node.synced().await;
        node.fold().await;
        assert_eq!(node.local(), [top + 3]);
        assert_eq!(node.hand_off().await, values(303));
    });
}

/// Bundles leave the replica's position at the activation's seed. The files
/// must go anyway, and the handoff must not ask for them.
#[test]
fn a_handoff_after_a_fold_of_bundled_rows_uploads_only_the_tail() {
    run(async {
        let facet = crate::engine_api::facet_cell(CELL, &["facet".to_string()]);
        for cell in [CELL, facet.as_str()] {
            let node = Node::start(cell).await;
            let top = node.write(1..=6);
            node.tiered(1..=top).await;
            node.credit(top);
            node.fold().await;
            assert_eq!(node.local(), [top]);

            node.write(7..=8);
            assert_eq!(node.hand_off().await, values(8));
        }
    });
}

#[test]
fn rows_that_no_fold_covers_stay_and_reach_the_successor() {
    run(async {
        let node = Node::start(CELL).await;
        let top = node.write(1..=6);
        // The rest is durable only in a bundle.
        node.tiered(1..=3).await;
        node.credit(top);
        node.fold().await;
        assert_eq!(node.local(), (4..=top).collect::<Vec<_>>());
        assert_eq!(node.hand_off().await, values(6));
    });
}

/// The bundle flush reads above `durable_txid`, which can lag the fold.
#[test]
fn a_fold_ahead_of_the_durable_watermark_keeps_the_uncredited_files() {
    run(async {
        let node = Node::start(CELL).await;
        let top = node.write(1..=6);
        node.tiered(1..=top).await;
        node.credit(2);
        node.fold().await;
        assert_eq!(node.local(), (3..=top).collect::<Vec<_>>());

        // The next round finds nothing to fold, and deletes the rest.
        node.credit(top);
        assert_eq!(node.fold().await, CompactionOutcome::Current);
        assert_eq!(node.local(), [top]);
    });
}

#[test]
fn a_failed_fold_deletes_nothing() {
    run(async {
        let node = Node::start(CELL).await;
        let top = node.write(1..=4);
        node.synced().await;
        node.store.refuse_l1.store(true, Ordering::SeqCst);
        assert_eq!(node.fold().await, CompactionOutcome::Failed);
        assert_eq!(node.local(), (1..=top).collect::<Vec<_>>());

        node.store.refuse_l1.store(false, Ordering::SeqCst);
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        assert_eq!(node.local(), [top]);
    });
}

/// A drain stages rows and uploads them off the mutex. A fold that covers
/// later rows meanwhile must not be undone by the drain's own credit.
#[test]
fn a_drain_that_ends_after_a_later_fold_does_not_ask_for_deleted_files() {
    run(async {
        let node = Node::start(CELL).await;
        node.write(1..=3);
        node.store.hold_l0.store(true, Ordering::SeqCst);
        let drain = asyncrt::spawn(sync_cell(node.handle()));
        node.store.held.notified().await;

        let top = node.write(4..=6);
        node.tiered(1..=top).await;
        node.credit(top);
        node.fold().await;
        assert_eq!(node.local(), [top]);
        node.store.release.notify_one();
        assert_eq!(drain.await.unwrap(), Some(true));

        node.write(7..=7);
        assert_eq!(node.hand_off().await, values(7));
    });
}

#[test]
fn a_clean_reload_continues_from_the_file_that_stays() {
    run(async {
        let node = Node::start(CELL).await;
        node.write(1..=4);
        node.synced().await;
        node.fold().await;
        node.ltx.close_for_reload(CELL, 1).await.unwrap();
        activate(&node.ltx, CELL, 1, false, true).await;
        let top = node.write(5..=6);
        node.synced().await;
        node.fold().await;
        assert_eq!(node.local(), [top]);
        assert_eq!(node.hand_off().await, values(6));
    });
}

/// Records what a ship round reads, and confirms it.
#[derive(Default)]
struct Shipped(Mutex<Vec<u64>>);

impl Shipper for Shipped {
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        _covered_seq: u64,
    ) -> std::pin::Pin<Box<dyn Future<Output = ShipCompletion> + Send + 'static>> {
        let mut shipped = self.0.lock().unwrap();
        shipped.extend(batch.iter().map(|entry| entry.txid));
        let last = shipped.len() as u64;
        Box::pin(std::future::ready(ShipCompletion::unreserved(Some(last))))
    }

    fn active(&self) -> bool {
        true
    }

    fn epoch(&self) -> u64 {
        1
    }
}

/// A new or reset pipeline starts the ship capture below the deleted files.
#[test]
fn a_ship_round_skips_deleted_files_and_still_proves_the_tail() {
    run(async {
        let node = Node::start(CELL).await;
        let folded = node.write(1..=6);
        node.tiered(1..=folded).await;
        node.credit(folded);
        node.fold().await;
        assert_eq!(node.local(), [folded]);
        let top = node.write(7..=8);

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
        let shipper = Arc::new(Shipped::default());
        let _registration = node.ltx.register_targets(RegisteredTargets {
            shipper: shipper.clone(),
            manager: Arc::new(manager),
        });
        let handle = node.handle();
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        node.ltx.dirty_ship.notify_one();
        asyncrt::timeout(Duration::from_secs(20), async {
            while handle.shipped_seq.load(Ordering::SeqCst) < ticket {
                asyncrt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the ship round credits the ticket");
        assert_eq!(*shipper.0.lock().unwrap(), [folded, folded + 1, top]);
        assert_eq!(handle.shipped_txid.load(Ordering::SeqCst), top);
    });
}

/// A handoff holds compaction off, and a closed replica no longer owns its
/// path: another activation can write the same names there.
#[test]
fn retention_stops_for_a_handoff_and_for_a_closed_replica() {
    run(async {
        let node = Node::start(CELL).await;
        let top = node.write(1..=4);
        node.synced().await;
        let handle = node.handle();
        let all: Vec<_> = (1..=top).collect();

        let pause = HandoffCompactionPause::new(&handle).unwrap();
        retain_local_l0(&handle, top).await;
        assert_eq!(node.local(), all);
        drop(pause);

        close_replica(&handle).unwrap();
        retain_local_l0(&handle, top).await;
        assert_eq!(node.local(), all);
    });
}

/// Folds, drains and commits run at once, and the handoff starts while folds
/// still do.
#[test]
fn concurrent_captures_drains_and_folds_lose_nothing() {
    run(async {
        let node = Arc::new(Node::start(CELL).await);
        let done = Arc::new(AtomicBool::new(false));
        let writer = {
            let (node, done) = (node.clone(), done.clone());
            asyncrt::blocking(move || {
                for value in 1..=300 {
                    node.write(value..=value);
                }
                done.store(true, Ordering::SeqCst);
            })
        };
        let drains = {
            let (node, done) = (node.clone(), done.clone());
            asyncrt::spawn(async move {
                while !done.load(Ordering::SeqCst) {
                    node.synced().await;
                }
            })
        };
        let folds = {
            let handle = node.handle();
            asyncrt::spawn(async move {
                let mut advanced = 0;
                loop {
                    let now = asyncrt::mono_ms();
                    match compact_cell(handle.clone(), now, "test", true, None).await {
                        CompactionOutcome::Advanced => advanced += 1,
                        CompactionOutcome::Current => {
                            asyncrt::sleep(Duration::from_millis(1)).await
                        }
                        CompactionOutcome::Cancelled => break advanced,
                        CompactionOutcome::Failed => panic!("fold failed"),
                    }
                }
            })
        };
        writer.await.unwrap();
        drains.await.unwrap();
        assert!(node.local().len() < 300, "folds deleted files meanwhile");
        assert_eq!(node.hand_off().await, values(300));
        assert!(folds.await.unwrap() > 1);
    });
}
