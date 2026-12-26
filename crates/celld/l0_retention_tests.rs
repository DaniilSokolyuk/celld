// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A fold into L1 deletes the local L0 files that it covers, and never one
//! that a capture, a drain, a handoff or a reload still reads.

#![allow(clippy::disallowed_methods)]

use super::bundling::{Bundling, Patience};
use super::*;
use celld_ltx::object_store::{self, memory::InMemory, path::Path as ObjPath};
use futures_util::{stream::BoxStream, TryStreamExt};
use std::future::Future;

#[path = "pack_round_tests.rs"]
mod pack_round;

const CELL: &str = "Room:a";

fn run(test: impl Future<Output = ()>) {
    asyncrt::unit_test_runtime().block_on(test);
}

/// A bucket that can refuse every L1 object or one L0 object, or hold one L0
/// upload.
///
/// `CELLD_TEST_S3=http://127.0.0.1:9000` puts the objects of each test into a bucket of
/// its own behind that address. The memory answers in one place what S3 answers in
/// another: a listing, a range, an upload in parts.
#[derive(Debug)]
struct Store {
    inner: Arc<dyn ObjectStore>,
    s3: Option<S3>,
    refuse_l1: AtomicBool,
    hold_l0: AtomicBool,
    /// The L0 upload that fails, counted from 1. 0 refuses none.
    refuse_l0: AtomicU64,
    /// The L0 uploads so far, refused ones too.
    l0_puts: AtomicU64,
    /// The reads of LTX objects and the listings of them.
    object_reads: AtomicU64,
    /// Snapshots of a whole database.
    bases: AtomicU64,
    /// The bytes of the objects that join epochs, and of these snapshots.
    folded_bytes: AtomicU64,
    /// Every upload of an object.
    object_puts: AtomicU64,
    /// The object of a fold gets no answer.
    hang_folds: AtomicBool,
    /// The listings of LTX objects.
    listings: AtomicU64,
    /// What another writer does right before the listing with this number.
    meanwhile: Mutex<Option<(u64, Meanwhile)>>,
    held: Notify,
    release: Notify,
}

/// Objects that arrive, with their bytes, and objects that go.
#[derive(Clone, Debug, Default)]
struct Meanwhile {
    put: Vec<(ObjPath, bytes::Bytes)>,
    delete: Vec<ObjPath>,
}

impl Meanwhile {
    async fn apply(self, store: &dyn ObjectStore) {
        for (path, bytes) in self.put {
            store.put(&path, bytes.into()).await.unwrap();
        }
        for path in self.delete {
            store.delete(&path).await.unwrap();
        }
    }
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // A paged read asks for this name, and signs its own requests to S3.
        self.inner.fmt(f)
    }
}

#[derive(Clone, Debug)]
struct S3 {
    endpoint: String,
    bucket: String,
}

impl Default for Store {
    fn default() -> Self {
        static BUCKETS: AtomicU64 = AtomicU64::new(0);
        let s3 = std::env::var("CELLD_TEST_S3").ok().map(|endpoint| S3 {
            endpoint,
            bucket: format!(
                "test-{}-{}",
                std::process::id(),
                BUCKETS.fetch_add(1, Ordering::Relaxed)
            ),
        });
        let inner: Arc<dyn ObjectStore> = match &s3 {
            None => Arc::new(InMemory::new()),
            Some(s3) => {
                let key = Some(test_credentials());
                node_config(&s3.bucket, Some(&s3.endpoint), "us-east-1", key.as_ref())
                    .build_store()
                    .unwrap()
            }
        };
        Self {
            inner,
            s3,
            refuse_l1: Default::default(),
            hold_l0: Default::default(),
            refuse_l0: Default::default(),
            l0_puts: Default::default(),
            object_reads: Default::default(),
            bases: Default::default(),
            folded_bytes: Default::default(),
            object_puts: Default::default(),
            hang_folds: Default::default(),
            listings: Default::default(),
            meanwhile: Default::default(),
            held: Default::default(),
            release: Default::default(),
        }
    }
}

fn test_credentials() -> StorageCredentials {
    StorageCredentials {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    }
}

impl Store {
    fn count_read(&self, key: &str) {
        if key.contains("/ltx") {
            self.object_reads.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn count_listing(&self, prefix: Option<&ObjPath>) -> Option<Meanwhile> {
        let key = prefix.map_or("", |prefix| prefix.as_ref());
        self.count_read(key);
        if !key.contains("/ltx") {
            return None;
        }
        let listing = self.listings.fetch_add(1, Ordering::SeqCst) + 1;
        let mut meanwhile = self.meanwhile.lock().unwrap();
        let now = meanwhile.take_if(|(at, _)| *at == listing);
        now.map(|(_, meanwhile)| meanwhile)
    }

    /// Count an L0 upload, and refuse it when the test asked for that.
    fn count_l0(&self, location: &ObjPath) -> object_store::Result<()> {
        if !location.to_string().contains("/0000/") {
            return Ok(());
        }
        let upload = self.l0_puts.fetch_add(1, Ordering::SeqCst) + 1;
        if upload == self.refuse_l0.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "refused".into(),
            });
        }
        Ok(())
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
        self.object_puts.fetch_add(1, Ordering::SeqCst);
        if key.contains("/0009/") {
            self.bases.fetch_add(1, Ordering::SeqCst);
        }
        if key.contains("/0008/") || key.contains("/0009/") {
            let bytes = payload.content_length() as u64;
            if self.hang_folds.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            self.folded_bytes.fetch_add(bytes, Ordering::SeqCst);
        }
        self.count_l0(location)?;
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
        if location.to_string().contains("/0009/") {
            self.bases.fetch_add(1, Ordering::SeqCst);
        }
        self.count_l0(location)?;
        if location.to_string().contains("/0000/") && self.hold_l0.swap(false, Ordering::SeqCst) {
            self.held.notify_one();
            self.release.notified().await;
        }
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.count_read(location.as_ref());
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        let Some(meanwhile) = self.count_listing(prefix) else {
            return self.inner.list(prefix);
        };
        let (inner, prefix) = (self.inner.clone(), prefix.cloned());
        let listed = async move {
            meanwhile.apply(inner.as_ref()).await;
            Ok::<_, object_store::Error>(inner.list(prefix.as_ref()))
        };
        Box::pin(futures_util::stream::once(listed).try_flatten())
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        if let Some(meanwhile) = self.count_listing(prefix) {
            meanwhile.apply(self.inner.as_ref()).await;
        }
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
    epoch: u64,
    /// The VFS of a paged activation.
    vfs: Option<String>,
}

fn start(watch: &Path, store: Arc<Store>) -> LtxRepl {
    start_with(watch, store, |_| Ok(None))
}

fn start_with(
    watch: &Path,
    store: Arc<Store>,
    env: impl Fn(&str) -> anyhow::Result<Option<String>>,
) -> LtxRepl {
    let s3 = store.s3.clone();
    LtxRepl::assemble(
        watch,
        store,
        TimestampMetadataKey::default(),
        s3.as_ref().map_or("test", |s3| &s3.bucket).into(),
        String::new(),
        s3.as_ref().map(|s3| s3.endpoint.clone()),
        s3.as_ref().map_or("auto", |_| "us-east-1").into(),
        s3.as_ref().map(|_| test_credentials()),
        Some(CompactionConfig {
            min_txids: u64::MAX,
            min_bytes: u64::MAX,
            concurrency: 1,
            span_ms: None,
        }),
        // Under a shipper the sync loop leaves a cell alone this long.
        3_600_000,
        production_ltx_host(),
        None,
        DEFAULT_DURABILITY_TIMEOUT_SECS * 1_000,
        LtxConfig::from_lookup(env),
    )
}

async fn activate(
    ltx: &LtxRepl,
    cell: &str,
    epoch: u64,
    fresh: bool,
    resume_local: bool,
) -> ActivationResult {
    ltx.activate(ActivationOptions {
        cell,
        epoch,
        fresh,
        took_over: !fresh && !resume_local,
        resume_local,
        prior: None,
    })
    .await
    .unwrap()
}

impl Node {
    async fn start(cell: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::default());
        let ltx = start(&directory.path().join("node"), store.clone());
        Self::start_on(directory, store, ltx, cell).await
    }

    /// A node whose folds join the transactions of `span_ms` at most.
    async fn start_with_span(cell: &str, span_ms: u64) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::default());
        let mut ltx = start(&directory.path().join("node"), store.clone());
        ltx.compaction_span_ms = Some(span_ms);
        Self::start_on(directory, store, ltx, cell).await
    }

    async fn start_on(
        directory: tempfile::TempDir,
        store: Arc<Store>,
        ltx: LtxRepl,
        cell: &str,
    ) -> Self {
        let ltx = Arc::new(ltx);
        activate(&ltx, cell, 1, true, false).await;
        let node = Self {
            directory,
            store,
            ltx,
            cell: cell.into(),
            epoch: 1,
            vfs: None,
        };
        node.sql("CREATE TABLE t (value INTEGER);");
        node.capture();
        node
    }

    fn sql(&self, sql: &str) {
        let connection = self.connect();
        connection.busy_timeout(Duration::from_secs(10)).unwrap();
        connection.execute_batch(sql).unwrap();
    }

    fn connect(&self) -> rusqlite::Connection {
        let path = self.ltx.db_path(&self.cell, self.epoch);
        let flags = rusqlite::OpenFlags::default();
        match &self.vfs {
            Some(vfs) => rusqlite::Connection::open_with_flags_and_vfs(path, flags, vfs.as_str()),
            None => rusqlite::Connection::open_with_flags(path, flags),
        }
        .unwrap()
    }

    fn handle(&self) -> CellHandle {
        self.ltx.cells.lock().unwrap()[&(self.cell.clone(), self.epoch)].clone()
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
            .sync_wait(&self.cell, self.epoch, Duration::from_secs(10))
            .await;
        if let SyncWait::Failed(error) = &synced {
            panic!("no proof: {error:#}");
        }
        assert!(matches!(synced, SyncWait::Durable));
    }

    /// Let this shipper prove the writes of the node.
    fn ship_to(&self, shipper: Arc<Shipped>) -> Option<DurabilityRegistration> {
        let bucket = self.directory.path().join("bucket.sqlite");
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
            self.ltx.clone(),
            Arc::new(crate::peer_auth::PeerAuth::new([0; 32], "node").unwrap()),
            celld_logic::log_evict::EvictionPolicy::default(),
        );
        self.ltx.register_targets(RegisteredTargets {
            shipper,
            manager: Arc::new(manager),
        })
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
        let meta = Db::meta_path_for_path(self.ltx.db_path(&self.cell, self.epoch));
        // There is none before the first write.
        let entries = std::fs::read_dir(celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0));
        let mut txids: Vec<u64> = (entries.into_iter().flatten())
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
        self.hand_off_with_budget(1).await
    }

    async fn hand_off_with_budget(&self, snapshot_bytes: u64) -> Vec<i64> {
        self.ltx
            .snapshot_budget_bytes
            .store(snapshot_bytes, Ordering::Relaxed);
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

/// The rows of a cell go to the followers and to the bucket as they are captured.
/// Each checkpoint of the WAL once added an image of the whole database, up to
/// eight times the rows of a small one, and the cells of a busy node sent theirs in
/// the same second. That second killed a small pod.
#[test]
fn a_steady_writer_ships_its_rows_and_not_its_database() {
    run(async {
        let node = Node::start(CELL).await;
        node.sql("CREATE TABLE blobs (value BLOB);");
        for _ in 0..800 {
            node.sql("INSERT INTO blobs VALUES (randomblob(4000));");
            node.capture();
        }
        let meta = Db::meta_path_for_path(node.ltx.db_path(CELL, 1));
        let files = std::fs::read_dir(celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0));
        let shipped: u64 = files
            .unwrap()
            .map(|file| file.unwrap().metadata().unwrap().len())
            .sum();
        assert!(shipped < 3 * 800 * 4000, "{shipped} bytes for 3200000");
    });
}

/// Three groups of transactions with a pause between them. Each is an object, so the end
/// of each stays a point, and a cell that leaves folds the last one before its snapshot.
#[test]
fn a_fold_joins_no_more_than_its_time() {
    const SPAN_MS: u64 = 2_000;
    run(async {
        let node = Node::start_with_span(CELL, SPAN_MS).await;
        let mut ends = Vec::new();
        for group in 0..3 {
            let first = 1 + 3 * group;
            ends.push(node.write(first..=first + 2));
            asyncrt::sleep(Duration::from_millis(SPAN_MS + 200)).await;
        }
        let top = ends[2];
        node.tiered(1..=top).await;
        node.credit(top);
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        assert_eq!(node.objects(1).await, [(1, ends[0])]);
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        let artifact = node.ltx.evict(CELL, 1, false, None).await.unwrap();
        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        let folds = [(1, ends[0]), (ends[0] + 1, ends[1]), (ends[1] + 1, top)];
        assert_eq!(node.objects(1).await, folds);
    });
}

/// There is no timer: the next write sees that the first one has waited long enough.
/// Without the setting only the number and the bytes count.
#[test]
fn a_write_starts_the_fold_of_an_older_one() {
    run(async {
        let with = Node::start_with_span(CELL, 500).await;
        let without = Node::start(CELL).await;
        for node in [&with, &without] {
            let first = node.write(1..=1);
            node.tiered(1..=first).await;
            node.credit(first);
            maybe_queue_compaction(&node.handle(), first);
        }
        asyncrt::sleep(Duration::from_millis(1_000)).await;
        for node in [&with, &without] {
            assert_eq!(node.objects(1).await, []);
            let second = node.write(2..=2);
            node.tiered(second..=second).await;
            node.credit(second);
            maybe_queue_compaction(&node.handle(), second);
        }
        for _ in 0..200 {
            if !with.objects(1).await.is_empty() {
                break;
            }
            asyncrt::sleep(Duration::from_millis(20)).await;
        }
        // The second one is young, so it waits for its own turn and is no upload yet.
        asyncrt::sleep(Duration::from_millis(200)).await;
        assert_eq!(with.objects(1).await.len(), 1);
        let covered = with.objects(1).await[0].1;
        let last = with.handle().durable_txid.load(Ordering::SeqCst);
        assert!(covered < last, "{covered} {last}");
        assert_eq!(without.objects(1).await, []);
    });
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
        assert!(matches!(drain.await.unwrap(), Some(Ok(()))));

        node.write(7..=7);
        assert_eq!(node.hand_off().await, values(7));
    });
}

/// A snapshot takes the memory of the whole database, however small it is once
/// compressed.
#[test]
fn a_snapshot_is_declined_by_the_size_of_the_database_and_not_of_the_image() {
    run(async {
        let node = Node::start(CELL).await;
        node.sql("CREATE TABLE b (bytes BLOB); INSERT INTO b VALUES (zeroblob(8 << 20));");
        node.capture();
        node.write(1..=2);
        assert_eq!(node.hand_off_with_budget(4 << 20).await, values(2));
    });
}

/// Under bundles a handoff finds the whole life of the cell undrained. It
/// must not hold all of it in memory, nor upload one object per transaction,
/// nor start again after a refused upload.
#[test]
fn a_long_drain_goes_in_windows_and_continues_after_a_refused_one() {
    const FILE: usize = 3 << 20;
    run(async {
        let node = Node::start(CELL).await;
        node.sql("CREATE TABLE b (bytes BLOB);");
        node.write(1..=2);
        for _ in 0..16 {
            node.sql(&format!("INSERT INTO b VALUES (randomblob({FILE}));"));
            node.capture();
        }
        node.write(3..=4);

        let before = node.store.l0_puts.load(Ordering::SeqCst);
        // The second window fails once.
        node.store.refuse_l0.store(before + 2, Ordering::SeqCst);
        assert!(matches!(sync_cell(node.handle()).await, Some(Err(_))));
        assert!(matches!(sync_cell(node.handle()).await, Some(Ok(()))));

        let objects: Vec<_> = node.store.inner.list(None).try_collect().await.unwrap();
        let sizes: Vec<u64> = objects
            .iter()
            .filter(|object| object.location.to_string().contains("/0000/"))
            .map(|object| object.size)
            .collect();
        let window = (DRAIN_WINDOW_BYTES + 2 * FILE) as u64;
        assert!(sizes.iter().all(|size| *size < window), "{sizes:?}");
        assert!((3..=5).contains(&sizes.len()), "{sizes:?}");
        // Only the refused window went up twice.
        let uploads = node.store.l0_puts.load(Ordering::SeqCst) - before;
        assert_eq!(uploads, sizes.len() as u64 + 1);
        assert_eq!(node.hand_off().await, values(4));
    });
}

/// The file of a large transaction goes up from the disk, by itself, and the bucket
/// has the bytes that the disk has. The small ones around it are merged as before.
#[test]
fn a_large_transaction_goes_up_from_the_disk_between_small_ones() {
    run(async {
        let node = Node::start(CELL).await;
        node.sql("CREATE TABLE b (bytes BLOB);");
        node.write(1..=2);
        node.sql("INSERT INTO b VALUES (randomblob(9 << 20));");
        let large = {
            let txid = node.capture();
            let handle = node.handle();
            let mut replica = handle.replica.lock().unwrap();
            let db = managed_db_mut(&mut replica).unwrap();
            // A checkpoint can have added a small one behind it.
            let files = (1..=txid).map(|txid| {
                let file = db.read_ltx_file(0, TXID(txid), TXID(txid));
                (txid, file.unwrap())
            });
            files.max_by_key(|(_, bytes)| bytes.len()).unwrap()
        };
        assert!(large.1.len() > 9 << 20);
        node.write(3..=4);

        let before = node.store.l0_puts.load(Ordering::SeqCst);
        node.store.refuse_l0.store(before + 2, Ordering::SeqCst);
        assert!(matches!(sync_cell(node.handle()).await, Some(Err(_))));
        assert!(node.handle().durable_txid.load(Ordering::SeqCst) < large.0);
        assert!(matches!(sync_cell(node.handle()).await, Some(Ok(()))));

        let objects: Vec<_> = node.store.inner.list(None).try_collect().await.unwrap();
        let mut found = Vec::new();
        for object in objects {
            if object.location.to_string().contains("/0000/") {
                let read = node.store.inner.get(&object.location).await.unwrap();
                found.push(read.bytes().await.unwrap().to_vec());
            }
        }
        assert_eq!(found.iter().filter(|bytes| **bytes == large.1).count(), 1);
        assert_eq!(
            found.iter().filter(|bytes| bytes.len() > 1 << 20).count(),
            1
        );
        assert_eq!(node.hand_off().await, values(4));
    });
}

/// Rows for three windows, and the drain of them, held in its first upload.
async fn held_in_the_first_window() -> (Node, u64, asyncrt::TaskHandle<Drained>) {
    let node = Node::start(CELL).await;
    node.sql("CREATE TABLE b (bytes BLOB);");
    node.write(1..=2);
    for _ in 0..15 {
        node.sql("INSERT INTO b VALUES (randomblob(3 << 20));");
        node.capture();
    }
    let top = node.write(3..=3);
    node.store.hold_l0.store(true, Ordering::SeqCst);
    let drain = asyncrt::spawn(sync_cell(node.handle()));
    node.store.held.notified().await;
    (node, top, drain)
}

type Drained = Option<anyhow::Result<()>>;

/// The replica is free between two windows. A fold that deletes the files of
/// the next window, and a commit, must not break the drain.
#[test]
fn a_fold_between_two_windows_takes_nothing_from_the_drain() {
    run(async {
        let (node, top, drain) = held_in_the_first_window().await;
        // The bucket holds a part of the second window, and L1 covers it.
        let folded = top - 6;
        node.tiered(1..=folded).await;
        node.credit(folded);
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        assert!(!node.local().contains(&(folded - 1)));
        node.write(4..=5);
        node.store.release.notify_one();
        assert!(matches!(drain.await.unwrap(), Some(Ok(()))));
        assert!(node.handle().durable_txid.load(Ordering::SeqCst) >= top);
        assert_eq!(node.hand_off().await, values(5));
    });
}

/// Another drain of the same cell, a commit and an eviction run while the
/// first drain is between two windows. Windows of the two can overlap.
#[test]
fn an_eviction_between_two_windows_hands_off_every_row() {
    run(async {
        let (node, _, drain) = held_in_the_first_window().await;
        node.write(4..=5);
        assert_eq!(node.hand_off().await, values(5));
        // The eviction closed the replica, so the first drain proves nothing.
        node.store.release.notify_one();
        assert!(drain.await.unwrap().is_none());
    });
}

/// A close between two windows ends the drain without a proof of the rest.
#[test]
fn a_close_between_two_windows_credits_only_what_the_bucket_holds() {
    run(async {
        let (node, top, drain) = held_in_the_first_window().await;
        let handle = node.handle();
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        close_replica(&handle).unwrap();
        node.store.release.notify_one();
        assert!(drain.await.unwrap().is_none());
        assert!(handle.durable_txid.load(Ordering::SeqCst) < top);
        assert!(handle.synced_seq.load(Ordering::SeqCst) < ticket);
    });
}

#[test]
fn a_clean_reload_continues_from_the_file_that_stays() {
    run(async {
        let node = Node::start(CELL).await;
        node.write(1..=4);
        node.synced().await;
        node.fold().await;
        node.ltx.close_for_reload(CELL, 1, true).await.unwrap();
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

        let shipper = Arc::new(Shipped::default());
        let _registration = node.ship_to(shipper.clone());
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

/// The packing of a large write can take many seconds. Here it takes as long as the test
/// wants, and another cell gets its proofs meanwhile: beside a second request of the large
/// one, beside a large write that writes over the WAL of the one before, and beside one that
/// nobody waits for.
#[test]
#[allow(clippy::await_holding_lock)] // This is what holds the packing up.
fn no_cell_waits_for_the_packing_of_another() {
    const SMALL: &str = "Room:b";
    run(async {
        let node = Node::start(CELL).await;
        activate(&node.ltx, SMALL, 1, true, false).await;
        let connection = node.connect();
        let handle = node.handle();
        crate::commit_signal::watch(&connection, &handle.commits);
        let small = rusqlite::Connection::open(node.ltx.db_path(SMALL, 1)).unwrap();
        small.execute_batch("CREATE TABLE t (value)").unwrap();
        let _registration = node.ship_to(Arc::default());
        let proof = |cell: &'static str| {
            let ltx = node.ltx.clone();
            asyncrt::spawn(async move { ltx.await_durable(cell, 1, 0).await })
        };
        connection
            .execute_batch("CREATE TABLE blobs (value)")
            .unwrap();
        proof(CELL).await.unwrap().unwrap();
        for asked in [true, true, false] {
            let packing = handle.replica.lock().unwrap();
            connection
                .execute_batch("INSERT INTO blobs VALUES (randomblob(8000000))")
                .unwrap();
            let mut proofs = Vec::new();
            if asked {
                proofs.push(proof(CELL));
                asyncrt::sleep(Duration::from_millis(200)).await;
                connection
                    .execute_batch("INSERT INTO t VALUES (1)")
                    .unwrap();
                proofs.push(proof(CELL));
            }
            // Longer than a write without a request waits for its upload.
            for _ in 0..15 {
                small.execute_batch("INSERT INTO t VALUES (1)").unwrap();
                let proven = asyncrt::timeout(Duration::from_secs(5), proof(SMALL)).await;
                proven
                    .expect("it waits for the large one")
                    .unwrap()
                    .unwrap();
                asyncrt::sleep(Duration::from_millis(100)).await;
            }
            let ticket = handle.req_seq.load(Ordering::SeqCst);
            assert!(handle.shipped_seq.load(Ordering::SeqCst) < ticket);
            drop(packing);
            for proof in proofs {
                let proven = asyncrt::timeout(Duration::from_secs(20), proof).await;
                proven.expect("no proof of the large one").unwrap().unwrap();
            }
            let proven = async {
                while handle.synced_seq.load(Ordering::SeqCst) < ticket
                    && handle.shipped_seq.load(Ordering::SeqCst) < ticket
                {
                    asyncrt::sleep(Duration::from_millis(5)).await;
                }
            };
            asyncrt::timeout(Duration::from_secs(20), proven)
                .await
                .expect("a write that nobody asked about is not proven");
        }
    });
}

/// A packing leaves its tickets for the next round, which then packs nothing of the cell.
/// One that failed leaves the cell to the round, and its rows still count as new.
#[test]
fn a_packing_tells_the_round_what_it_has() {
    run(async {
        let node = Node::start(CELL).await;
        let handle = node.handle();
        let connection = node.connect();
        crate::commit_signal::watch(&connection, &handle.commits);
        let meta = Db::meta_path_for_path(node.ltx.db_path(CELL, 1));
        let packed = celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0);
        // A file in the place of the directory. No permission holds a test that runs as root.
        let aside = format!("{packed}.aside");
        let fails = |fails: bool| match fails {
            true => {
                std::fs::rename(&packed, &aside).unwrap();
                std::fs::write(&packed, "").unwrap();
            }
            false => {
                std::fs::remove_file(&packed).unwrap();
                std::fs::rename(&aside, &packed).unwrap();
            }
        };
        let places = Arc::new(Semaphore::new(1));
        for failure in [false, true] {
            connection
                .execute_batch("INSERT INTO t VALUES (randomblob(8000000))")
                .unwrap();
            let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
            let new_pages = handle.commits.new_pages();
            let Way::Beside(place) = handle.packing.way(new_pages, &places) else {
                panic!("the cell is not packed beside the round");
            };
            if failure {
                fails(true);
            }
            let ended = Arc::new(Notify::new());
            packing::pack_beside(handle.clone(), place, ended.clone());
            asyncrt::timeout(Duration::from_secs(20), ended.notified())
                .await
                .expect("the packing does not end");
            if failure {
                fails(false);
            }
            let new_pages = handle.commits.new_pages();
            let Way::Round(tickets) = handle.packing.way(new_pages, &places) else {
                panic!("the round does not get the cell");
            };
            if !failure {
                assert_eq!((tickets, new_pages), (Some(ticket), 0));
            } else {
                assert_eq!(tickets, None);
                assert!(new_pages >= packing::LARGE_PAGES);
            }
        }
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

/// Pages every restore, as `CELLD_LTX_PAGED_MIN_MB=0` does.
fn start_paged(watch: &Path, store: Arc<Store>, hydrate_mbps: &str) -> LtxRepl {
    start_with(watch, store, |name| {
        Ok(match name {
            "CELLD_LTX_PAGED_MIN_MB" => Some("0".into()),
            "CELLD_LTX_HYDRATE_MBPS" => Some(hydrate_mbps.into()),
            _ => None,
        })
    })
}

/// Every row of the database, with the content of the pages behind the cut.
#[derive(Debug, PartialEq, Eq)]
struct Image {
    values: Vec<i64>,
    base: Vec<(i64, i64, Vec<u8>)>,
}

impl Node {
    /// Epoch 1 of a database of many pages, with values 1 to 3.
    async fn start_large() -> Self {
        Self::start_large_as(CELL).await
    }

    async fn start_large_as(cell: &str) -> Self {
        let node = Self::start(cell).await;
        node.sql(
            "CREATE TABLE base (id INTEGER PRIMARY KEY, written INTEGER, fill BLOB);
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 40)
             INSERT INTO base SELECT id, 0, randomblob(3000) FROM n;",
        );
        node.write(1..=3);
        node
    }

    /// Page the cell in at the next epoch, on a node that has only the bucket.
    async fn page_in(&self, hydrate_mbps: &str) -> Self {
        let epoch = self.epoch + 1;
        let directory = tempfile::tempdir().unwrap();
        let watch = directory.path().join("node");
        let ltx = Arc::new(start_paged(&watch, self.store.clone(), hydrate_mbps));
        let vfs = activate(&ltx, CELL, epoch, false, false).await.vfs;
        assert!(vfs.is_some(), "epoch {epoch} is paged");
        Self {
            directory,
            store: self.store.clone(),
            ltx,
            cell: CELL.into(),
            epoch,
            vfs,
        }
    }

    fn image(&self) -> Image {
        read_image(&self.connect())
    }

    async fn evict(&self) -> EvictionRestoreArtifact {
        let evicted = self.ltx.evict(&self.cell, self.epoch, false, None).await;
        evicted.unwrap()
    }

    /// This epoch's objects of one level in the bucket.
    async fn objects(&self, level: i32) -> Vec<(u64, u64)> {
        let client = self.ltx.client_for(&self.cell, self.epoch);
        let files = client.ltx_files(level, TXID(0)).await.unwrap();
        files.iter().map(|f| (f.min_txid.0, f.max_txid.0)).collect()
    }

    /// The epoch that the marker at `cut` names in the bucket, in the fold of the rows
    /// up to `top`.
    async fn marker_source(&self, cut: u64, top: u64) -> u64 {
        let client = self.ltx.client_for(&self.cell, self.epoch);
        let marker = client.open_ltx_file(1, TXID(cut), TXID(top)).await.unwrap();
        celld_ltx::ltx::Header::parse(&marker).unwrap().node_id
    }

    fn l0_key(&self, txid: u64) -> ObjPath {
        let (cell, epoch) = (&self.cell, self.epoch);
        ObjPath::from(format!(
            "cells/{cell}/ltx/e{epoch}/0000/{txid:016x}-{txid:016x}.ltx"
        ))
    }

    /// The local rows `txids`, as a gather returns them.
    fn rows(&self, txids: std::ops::RangeInclusive<u64>) -> Vec<(u64, Vec<u8>)> {
        let handle = self.handle();
        let mut replica = handle.replica.lock().unwrap();
        let db = managed_db_mut(&mut replica).unwrap();
        txids
            .map(|txid| {
                let row = db.read_ltx_file(0, TXID(txid), TXID(txid));
                (txid, row.unwrap())
            })
            .collect()
    }

    /// What a restore from the bucket alone holds.
    async fn restored(&self) -> Image {
        let watch = self.directory.path().join("restore");
        let ltx = start(&watch, self.store.clone());
        let restored = ltx.restore_snapshot(&self.cell).await.unwrap().unwrap();
        read_image(&rusqlite::Connection::open(restored.path()).unwrap())
    }
}

fn read_image(connection: &rusqlite::Connection) -> Image {
    let check: String = connection
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    let mut values = connection
        .prepare("SELECT value FROM t ORDER BY value")
        .unwrap();
    let values = values.query_map([], |row| row.get(0)).unwrap();
    let mut base = connection
        .prepare("SELECT id, written, fill FROM base ORDER BY id")
        .unwrap();
    let base = base
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap();
    Image {
        values: values.map(Result::unwrap).collect(),
        base: base.map(Result::unwrap).collect(),
    }
}

/// Each epoch deletes its local marker, and the next one still finds the
/// epoch below it through the marker in the bucket.
#[test]
fn paged_epochs_restore_after_their_local_markers_are_deleted() {
    run(async {
        // A sparse local file, and one that the background fill completes.
        for hydrate_mbps in ["0", "16"] {
            let mut node = Node::start_large().await;
            let mut image = node.image();
            node.evict().await;
            for epoch in 2..=4 {
                let paged = node.page_in(hydrate_mbps).await;
                assert!(paged.local().is_empty(), "nothing before the first write");
                assert_eq!(paged.image(), image, "epoch {epoch} paged in");

                let first = epoch as i64 * 10;
                paged.sql(&format!(
                    "UPDATE base SET written = {epoch} WHERE id = {epoch};"
                ));
                let top = paged.write(first..=first + 2);
                let cut = paged.local()[0];
                paged.synced().await;
                assert_eq!(paged.fold().await, CompactionOutcome::Advanced);
                assert_eq!(paged.objects(1).await, [(cut, top)]);
                assert_eq!(paged.local(), [top], "the marker {cut} is deleted");

                paged.write(first + 3..=first + 4);
                image = paged.image();
                assert_eq!(image.base[epoch - 1].1, epoch as i64);
                assert_eq!(image.values.len(), 3 + 5 * (epoch - 1));
                assert_eq!(paged.evict().await, EvictionRestoreArtifact::L0Chain);
                assert_eq!(paged.marker_source(cut, top).await, epoch as u64 - 1);
                assert_eq!(paged.restored().await, image);
                node = paged;
            }
        }
    });
}

/// The rows below the tail reached the bucket only through the fold, and the
/// replica's position never moved past the marker by itself.
#[test]
fn a_paged_handoff_after_a_fold_uploads_only_the_tail() {
    run(async {
        let first = Node::start_large().await;
        first.evict().await;
        let paged = first.page_in("0").await;
        let top = paged.write(4..=8);
        let cut = paged.local()[0];
        paged.tiered(cut..=top).await;
        paged.credit(top);
        paged.fold().await;
        assert_eq!(paged.local(), [top]);

        let end = paged.write(9..=10);
        let image = paged.image();
        assert_eq!(paged.evict().await, EvictionRestoreArtifact::L0Chain);
        assert_eq!(paged.objects(1).await, [(cut, top)]);
        assert_eq!(paged.objects(0).await.last(), Some(&(top + 1, end)));

        // A bundle keeps no per-cell object: only L1 and the tail.
        for txid in cut..=top {
            paged.store.delete(&paged.l0_key(txid)).await.unwrap();
        }
        assert_eq!(paged.objects(0).await, [(top + 1, end)]);
        assert_eq!(paged.restored().await, image);
        assert_eq!(paged.page_in("0").await.image(), image);
        assert_eq!(image.values, values(10));
    });
}

/// The node dies with rows that only its followers hold. The gather has a
/// break where the ship loop skipped files that retention had deleted.
#[test]
fn a_recovery_after_retention_continues_from_l1() {
    run(async {
        for paged in [false, true] {
            let mut node = Node::start_large().await;
            if paged {
                node.evict().await;
                node = node.page_in("0").await;
            }
            let folded = node.write(11..=15);
            let opener = if paged { node.local()[0] } else { 1 };
            node.tiered(opener..=folded).await;
            node.credit(folded);
            let shipped = node.rows(folded - 3..=folded - 2);
            node.fold().await;
            assert_eq!(node.objects(1).await, [(opener, folded)]);
            assert_eq!(node.local(), [folded]);
            let end = node.write(16..=18);
            let image = node.image();
            let tail = node.rows(folded + 1..=end);
            let mut gathered = shipped;
            gathered.extend(node.rows(folded..=end));

            for txid in opener..=folded {
                node.store.delete(&node.l0_key(txid)).await.unwrap();
            }
            assert_eq!(node.objects(0).await, []);

            for (name, rows) in [("tail", &tail), ("gathered", &gathered)] {
                // One node that never served the cell, and the one that did.
                let watch = node.directory.path().join(name);
                let other = start(&watch, node.store.clone());
                for ltx in [&other, &*node.ltx] {
                    let chain = ltx.chain_rows(CELL, node.epoch, rows.clone()).await;
                    let chain = chain.unwrap();
                    assert!(chain.hole.is_none(), "paged {paged}: {:?}", chain.hole);
                    assert_eq!((&chain.rows, chain.through), (&tail, end));
                }
                // A row that really is missing still counts as a hole.
                let chain = other.chain_rows(CELL, node.epoch, tail[1..].to_vec()).await;
                let chain = chain.unwrap();
                let hole = chain.hole.expect("a missing row is a hole");
                assert_eq!((hole.after, hole.rows[0].0), (folded, folded + 2));
                assert!(chain.rows.is_empty());
            }

            // Upload as the recovery does. The fold says what the marker said.
            let merged = LtxRepl::merge_l0_rows(&tail).unwrap();
            node.ltx
                .upload_raw_l0(CELL, node.epoch, folded + 1, end, &merged)
                .await
                .unwrap();
            assert_eq!(node.restored().await, image, "paged {paged}");
        }
    });
}

#[test]
fn a_failed_snapshot_after_retention_proves_the_l0_chain() {
    run(async {
        let node = Node::start_large().await;
        node.sql("CREATE TABLE big (value); INSERT INTO big VALUES (randomblob(4000000));");
        // The second capture finds the rows checkpointed into the database.
        node.capture();
        let top = node.capture();
        node.synced().await;
        node.fold().await;
        assert_eq!(node.local(), [top]);
        let end = node.write(4..=5);
        let image = node.image();

        let path = node.ltx.db_path(CELL, 1);
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        assert!(file.metadata().unwrap().len() > 4_000_000);
        file.set_len(1_000_000).unwrap();
        let handle = node.handle();
        assert_eq!(node.evict().await, EvictionRestoreArtifact::L0Chain);
        assert!(handle.snapshot_failed.load(Ordering::Relaxed));
        assert_eq!(node.objects(celld_ltx::replica::SNAPSHOT_LEVEL).await, []);
        assert_eq!(node.objects(0).await.last(), Some(&(top + 1, end)));
        assert_eq!(node.restored().await, image);

        let watch = node.directory.path().join("big");
        let ltx = start(&watch, node.store.clone());
        let restored = ltx.restore_snapshot(CELL).await.unwrap().unwrap();
        let length: i64 = rusqlite::Connection::open(restored.path())
            .unwrap()
            .query_row("SELECT sum(length(value)) FROM big", [], |row| row.get(0))
            .unwrap();
        assert_eq!(length, 4_000_000);
    });
}

/// A write waits a fixed time for its proof from the capture that covers it. A
/// bundle that ends before the newest rows of a cell covers no ticket of it.
#[test]
fn a_bundle_that_does_not_reach_a_ticket_starts_no_budget() {
    run(async {
        let node = Node::start(CELL).await;
        let top = node.write(1..=3);
        let handle = node.handle();
        // The background loop must not upload the cell first.
        handle.syncing.store(true, Ordering::SeqCst);
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let bundling = bundling(&node.ltx, WAITS);
        let capture = |max_bytes| {
            let work = vec![((node.cell.clone(), node.epoch), handle.clone())];
            bundling.capture(work, max_bytes, true)
        };
        let first = capture(1).await;
        assert_eq!((first.entries.len(), first.credits[0].1), (1, None));
        assert!(first.full.is_some());
        assert!(handle.capture_seq.load(Ordering::SeqCst) < ticket);

        let all = capture(usize::MAX).await;
        assert_eq!((all.credits[0].1, all.credits[0].2), (Some(ticket), top));
        assert!(all.full.is_none());
        assert_eq!(handle.capture_seq.load(Ordering::SeqCst), ticket);
    });
}

/// A bundle that waits for each cell for as long as it takes.
const WAITS: Patience = Patience {
    cell_ms: 0,
    all_ms: 0,
};

fn bundling(ltx: &LtxRepl, patience: Patience) -> Bundling {
    Bundling::new(patience, ltx.direct.clone(), ltx.dirty_ship.clone())
}

fn all_cells(ltx: &LtxRepl) -> Vec<((String, u64), CellHandle)> {
    let cells = ltx.cells.lock().unwrap();
    let all = cells.iter().map(|(key, cell)| (key.clone(), cell.clone()));
    all.collect()
}

/// The cells of the rows in the bundle, and how many it credits.
fn named(bundle: &BundleCapture) -> (Vec<&str>, usize) {
    let mut rows: Vec<_> = bundle.entries.iter().map(|row| row.cell.as_str()).collect();
    rows.dedup();
    (rows, bundle.credits.len())
}

const SMALL: &str = "Room:b";

async fn with_a_small_cell() -> Node {
    let node = Node::start_large().await;
    activate(&node.ltx, SMALL, 1, true, false).await;
    let small = rusqlite::Connection::open(node.ltx.db_path(SMALL, 1)).unwrap();
    small.execute_batch("CREATE TABLE t (value)").unwrap();
    node.write(1..=3);
    node
}

/// A bundle does not wait for a cell that is packed, and says nothing of it: the next owner
/// and the followers go by what the bucket has. After the packing the cell is in the bundle.
#[test]
fn a_bundle_passes_over_a_cell_that_is_packed() {
    run(async {
        let node = with_a_small_cell().await;
        let bundling = bundling(&node.ltx, WAITS);
        let packing = node.ltx.hold_packing(CELL, node.epoch);
        let first = bundling.capture(all_cells(&node.ltx), usize::MAX, true);
        let first = asyncrt::timeout(Duration::from_secs(10), first).await;
        let first = first.expect("the bundle waits for the packing");
        assert_eq!(named(&first), (vec![SMALL], 1));
        drop(packing);
        let next = loop {
            let next = bundling
                .capture(all_cells(&node.ltx), usize::MAX, true)
                .await;
            // The thread that held the cell may still be about to let it go.
            if next.credits.len() == 2 {
                break next;
            }
        };
        assert_eq!(named(&next), (vec![CELL, SMALL], 2));
    });
}

/// Longer than a busy disk takes for a cell that is not slow, or the bundle leaves that one
/// behind too and is empty.
const LONG: Patience = Patience {
    cell_ms: 3_000,
    all_ms: 0,
};

/// Only for a test in which every cell is slow.
const SHORT: Patience = Patience {
    cell_ms: 100,
    all_ms: 0,
};

/// The next capture of this cell for a bundle lasts until the sender goes.
fn hold_capture(ltx: &LtxRepl, cell: &str) -> std::sync::mpsc::Sender<()> {
    let (release, held) = std::sync::mpsc::channel();
    let handle = ltx.cells.lock().unwrap()[&(cell.to_string(), 1)].clone();
    *handle.packing.held.lock().unwrap() = Some(held);
    release
}

/// A capture that takes long keeps only its own cell out of the bundle, also when nothing
/// showed before that it would. It says nothing to the bucket or to the followers, and the
/// next round sends what it packed.
#[test]
fn a_bundle_leaves_a_slow_cell_behind() {
    use packing::Way;
    run(async {
        let node = with_a_small_cell().await;
        let handle = node.handle();
        // The background loop must not upload the cell, or hold it when a bundle comes.
        handle.syncing.store(true, Ordering::SeqCst);
        let durable = handle.durable_txid.load(Ordering::SeqCst);
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let bundling = bundling(&node.ltx, LONG);
        let capture = || bundling.capture(all_cells(&node.ltx), usize::MAX, true);
        let release = hold_capture(&node.ltx, CELL);
        for _ in 0..2 {
            // The second one does not begin with the cell again.
            let bundle = asyncrt::timeout(Duration::from_secs(30), capture()).await;
            let bundle = bundle.expect("the bundle waits for the slow cell");
            assert_eq!(named(&bundle), (vec![SMALL], 1));
        }
        let places = Arc::new(Semaphore::new(1));
        assert!(matches!(handle.packing.way(0, &places), Way::Wait));
        assert_eq!(handle.durable_txid.load(Ordering::SeqCst), durable);

        drop(release);
        let tickets = loop {
            match handle.packing.way(0, &places) {
                Way::Wait => asyncrt::sleep(Duration::from_millis(5)).await,
                Way::Round(tickets) => break tickets,
                Way::Beside(_) => panic!("nothing large was written"),
            }
        };
        assert_eq!(tickets, Some(ticket));
        assert_eq!(handle.durable_txid.load(Ordering::SeqCst), durable);
        assert_eq!(named(&capture().await), (vec![CELL, SMALL], 2));
    });
}

/// A cell that closes waits for the worker that a bundle left behind with it, and all its
/// rows are in the bucket then.
#[test]
fn a_cell_that_was_left_behind_closes_after_its_capture() {
    run(async {
        let node = with_a_small_cell().await;
        let bundling = bundling(&node.ltx, LONG);
        let image = node.image();
        let release = hold_capture(&node.ltx, CELL);
        let bundle = bundling.capture(all_cells(&node.ltx), usize::MAX, true);
        assert_eq!(named(&bundle.await), (vec![SMALL], 1));
        {
            let mut evicted = Box::pin(node.evict());
            let early = asyncrt::timeout(Duration::from_millis(300), &mut evicted).await;
            assert!(early.is_err(), "the cell closed under its capture");
            drop(release);
            evicted.await;
        }
        assert_eq!(node.restored().await, image);
    });
}

/// A node leaves only so many workers behind. With one more the bundle waits for its cell.
#[test]
fn a_bundle_waits_when_too_many_are_left_behind() {
    run(async {
        let node = Node::start(CELL).await;
        let slow: Vec<_> = (0..=bundling::LEFT_BEHIND)
            .map(|n| format!("Room:slow{n}"))
            .collect();
        let mut held = Vec::new();
        for cell in &slow {
            activate(&node.ltx, cell, 1, true, false).await;
            let writer = rusqlite::Connection::open(node.ltx.db_path(cell, 1)).unwrap();
            writer.execute_batch("CREATE TABLE t (value)").unwrap();
            held.push(hold_capture(&node.ltx, cell));
        }
        let bundling = bundling(&node.ltx, SHORT);
        let mut cells = all_cells(&node.ltx);
        cells.retain(|((cell, _), _)| slow.contains(cell));
        let mut bundle = Box::pin(bundling.capture(cells, usize::MAX, true));
        let early = asyncrt::timeout(Duration::from_secs(2), &mut bundle).await;
        assert!(early.is_err(), "a worker more was left behind");
        drop(held.pop());
        assert_eq!(
            named(&bundle.await),
            (vec![slow.last().unwrap().as_str()], 1)
        );
    });
}

/// Many cells that are each a little slow do not hold a bundle up either. The next one
/// begins with those that this one did not come to.
#[test]
fn a_bundle_ends_after_its_time() {
    run(async {
        let node = with_a_small_cell().await;
        let patience = Patience {
            cell_ms: 60_000,
            all_ms: 100,
        };
        let bundling = bundling(&node.ltx, patience);
        let release = hold_capture(&node.ltx, CELL);
        let bundle = bundling.capture(all_cells(&node.ltx), usize::MAX, true);
        let later = async {
            asyncrt::sleep(Duration::from_millis(500)).await;
            drop(release);
        };
        let (bundle, ()) = futures_util::join!(bundle, later);
        assert_eq!(named(&bundle), (vec![CELL], 1));
        assert_eq!(bundle.cut, Some((CELL.to_string(), 1)));
    });
}

/// A write whose cell closes before its capture hears of it at once, and not after the
/// minute that a queued write may wait while the node proves others.
#[test]
fn a_write_does_not_wait_for_a_cell_that_is_closed() {
    run(async {
        let node = Node::start(CELL).await;
        node.write(1..=3);
        let handle = node.handle();
        // The background loop must not upload the cell first.
        handle.syncing.store(true, Ordering::SeqCst);
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let wait = (node.ltx).wait_for_durability_ticket(&handle, CELL, node.epoch, ticket, false);
        let close = async {
            asyncrt::sleep(Duration::from_millis(50)).await;
            close_replica(&handle).unwrap();
        };
        let waited = asyncrt::timeout(Duration::from_secs(5), async {
            futures_util::future::join(wait, close).await.0
        });
        let error = waited.await.expect("it waits on").unwrap_err();
        assert!(error.to_string().contains("closed"), "{error}");
    });
}

/// Only an outage lets a large row go to a follower, and only one that fits.
#[test]
fn an_outage_moves_the_size_that_only_the_bucket_proves() {
    let of = |megabytes: Option<&str>| {
        let config = LtxConfig {
            memory_bytes: Some(256 << 20),
            ..LtxConfig::from_lookup(|name| {
                Ok(megabytes
                    .filter(|_| name == "CELLD_LOG_DIRECT_MB")
                    .map(Into::into))
            })
        };
        Direct::new(&config)
    };
    let direct = of(None);
    let takes = |sizes: [u64; 4]| sizes.map(|bytes| direct.takes(bytes));
    let sizes = [(4 << 20) - 1, 4 << 20, 16 << 20, (16 << 20) + 1];
    assert_eq!(takes(sizes), [false, true, true, true]);
    direct.note_upload(false);
    assert_eq!(takes(sizes), [false, false, false, true]);
    direct.note_upload(true);
    assert_eq!(takes(sizes), [false, true, true, true]);
    assert!(!of(Some("0")).takes(1 << 40));
}

/// Pages of zeros take little room in the bucket, and all of it in memory.
#[test]
fn a_small_chain_of_a_large_database_is_paged_in() {
    run(async {
        // Each chain is far below the limit, and one database is above it.
        for (rows, paged) in [(3, true), (1, false)] {
            let node = Node::start(CELL).await;
            node.sql("CREATE TABLE blobs (value BLOB);");
            for _ in 0..rows {
                node.sql("INSERT INTO blobs VALUES (zeroblob(1000000));");
            }
            let evicted = node.ltx.evict(CELL, 1, false, None).await;
            evicted.unwrap();
            let watch = node.directory.path().join("successor");
            let successor = start_with(&watch, node.store.clone(), |name| {
                let limit = name == "CELLD_LTX_PAGED_MIN_MB";
                Ok(limit.then(|| "2".into()))
            });
            let active = activate(&successor, CELL, 2, false, false).await;
            assert_eq!(active.vfs.is_some(), paged, "{rows} rows");
        }
    });
}

#[test]
fn a_small_container_makes_small_handoff_snapshots() {
    let mib = |count: u64| count << 20;
    let uploads = 10_000 * SNAPSHOT_BYTES_PER_MS;
    for (memory, budget) in [(None, uploads), (Some(256), mib(16)), (Some(4096), uploads)] {
        assert_eq!(snapshot_budget(10_000, memory.map(mib)), budget);
    }
}

/// A paged database shrinks below its cut while the background fill still walks
/// to the old end, and grows again.
#[test]
fn a_paged_database_that_shrank_stays_small() {
    run(async {
        let first = Node::start_large().await;
        first.sql(
            "WITH RECURSIVE n(id) AS (SELECT 100 UNION ALL SELECT id + 1 FROM n WHERE id < 2000)
             INSERT INTO base SELECT id, 0, randomblob(3000) FROM n;",
        );
        first.capture();
        first.evict().await;
        let paged = first.page_in("0").await;
        let path = paged.ltx.db_path(CELL, 2);
        let pages = || std::fs::metadata(&path).unwrap().len() / 4096;
        let checkpoint = || {
            paged.capture();
            let handle = paged.handle();
            let mut replica = handle.replica.lock().unwrap();
            let db = managed_db_mut(&mut replica).unwrap();
            db.checkpoint(celld_ltx::CheckpointMode::Truncate).unwrap();
        };
        let cut = pages();
        paged.sql("DELETE FROM base WHERE id >= 100; VACUUM;");
        checkpoint();
        let small = pages();
        assert!(small < cut / 10, "{small} of {cut}");
        let vfs = paged.vfs.as_deref().unwrap();
        let mut fill = celld_ltx::paged_vfs::Hydrator::open(vfs, &path).unwrap();
        while !fill.step(256).unwrap().complete() {}
        assert_eq!(pages(), small);

        for round in 10..13 {
            paged.write(round..=round);
            paged.sql(
                "INSERT INTO base SELECT id + 5000 + (SELECT max(id) FROM base), 1,
                 randomblob(3000) FROM base LIMIT 20;",
            );
            checkpoint();
        }
        let (image, grown) = (paged.image(), pages());
        paged.evict().await;
        assert_eq!(paged.restored().await, image);
        let other = start(&paged.directory.path().join("other"), paged.store.clone());
        let other = other.restore_snapshot(CELL).await.unwrap().unwrap();
        let restored = std::fs::metadata(other.path()).unwrap().len() / 4096;
        assert_eq!(restored, grown);
    });
}

#[path = "sleep_tests.rs"]
mod sleep_tests;

/// A limit of paging that is too low makes a request wait for thousands of single
/// pages, and one that is too high makes the first request wait for minutes.
#[test]
fn a_database_of_a_few_hundred_megabytes_is_downloaded_whole() {
    let config = LtxConfig::from_lookup(|_| Ok(None));
    assert_eq!(config.paged_min_bytes, 512 << 20);
}

/// A file that lost its end is no durable transaction: not when it lost it behind the
/// look of the drain, and not for the pass that follows, which finds it as it is.
/// The first case is from a review of another agent.
#[test]
fn a_transaction_file_that_lost_its_end_is_not_uploaded() {
    run(async {
        for mib in [9, 1] {
            let node = Node::start(CELL).await;
            node.synced().await;
            node.sql(&format!(
                "CREATE TABLE base (id INTEGER PRIMARY KEY, written INTEGER, fill BLOB);
                 INSERT INTO base VALUES (1, 0, randomblob({mib} << 20));"
            ));
            let through = node.capture();
            let handle = node.handle();
            let objects = node.store.object_puts.load(Ordering::SeqCst);
            let read = || read_drain_window(&handle, through, DRAIN_WINDOW_BYTES).unwrap();
            let window = read().unwrap();
            let (txid, large) = match &window.files {
                DrainFiles::Large(txid, _) => (*txid, true),
                DrainFiles::Small(files) => (files[0].0, false),
            };
            assert_eq!(large, mib == 9);
            let path = managed_db_mut(&mut handle.replica.lock().unwrap())
                .unwrap()
                .ltx_path(0, TXID(txid), TXID(txid));
            let whole = std::fs::read(&path).unwrap();
            std::fs::write(&path, &whole[..whole.len() * 2 / 3]).unwrap();
            if large {
                let error = upload_drain_window(&handle, 1, window).await.unwrap_err();
                assert!(matches!(error, celld_ltx::Error::Ltx(_)), "{error}");
            }
            assert!(read().is_err());
            assert!(sync_cell(handle.clone()).await.unwrap().is_err());
            assert_eq!(node.store.object_puts.load(Ordering::SeqCst), objects);
            assert!(handle.durable_txid.load(Ordering::SeqCst) < txid);

            std::fs::write(&path, &whole).unwrap();
            sync_cell(handle.clone()).await.unwrap().unwrap();
            assert_eq!(node.restored().await, node.image());
        }
    });
}
