// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! The destination tail hint of [`ReplicaCompactor`]: it bounds what a round
//! lists, and it changes neither the objects a round publishes nor the error
//! it returns.

use async_trait::async_trait;
use celld_ltx::client::ReplicaClient;
use celld_ltx::error::{Error, Result};
use celld_ltx::ltx::FileInfo;
use celld_ltx::object_store::memory::InMemory;
use celld_ltx::replica_compactor::{CompactionResult, DestinationTail, ReplicaCompactor};
use celld_ltx::{
    restore, BundleFetcher, BundleOverlayClient, Db, LocatedRow, LtxHost, ObjectStoreClient,
    ObjectStoreConfig, UploadFile, TXID,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// The listings one level served.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Listed {
    calls: usize,
    names: usize,
    /// Calls that started at the first object.
    full: usize,
}

/// Counts the listings of the client it wraps, and can hang after a
/// publication so that a caller drops the round there.
struct Counting<C> {
    inner: C,
    listed: Mutex<BTreeMap<i32, Listed>>,
    hang_after_write: AtomicBool,
    file_writes: AtomicUsize,
}

impl<C> Counting<C> {
    fn new(inner: C) -> Self {
        Self {
            inner,
            listed: Mutex::default(),
            hang_after_write: AtomicBool::new(false),
            file_writes: AtomicUsize::new(0),
        }
    }

    fn take(&self, level: i32) -> Listed {
        self.listed
            .lock()
            .unwrap()
            .remove(&level)
            .unwrap_or_default()
    }

    fn count(&self, level: i32, seek: TXID, files: &[FileInfo]) {
        let mut listed = self.listed.lock().unwrap();
        let listed = listed.entry(level).or_default();
        listed.calls += 1;
        listed.names += files.len();
        listed.full += usize::from(seek == TXID(0));
    }

    async fn written(&self, info: FileInfo) -> Result<FileInfo> {
        if self.hang_after_write.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(info)
    }
}

#[async_trait]
impl<C: ReplicaClient> ReplicaClient for Counting<C> {
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>> {
        let files = self.inner.ltx_files(level, seek).await?;
        self.count(level, seek, &files);
        Ok(files)
    }

    async fn ltx_files_bounded(
        &self,
        level: i32,
        seek: TXID,
        limit: usize,
    ) -> Result<Vec<FileInfo>> {
        let files = self.inner.ltx_files_bounded(level, seek, limit).await?;
        self.count(level, seek, &files);
        Ok(files)
    }

    async fn open_ltx_file(&self, level: i32, min: TXID, max: TXID) -> Result<Vec<u8>> {
        self.inner.open_ltx_file(level, min, max).await
    }

    async fn read_range(
        &self,
        level: i32,
        min: TXID,
        max: TXID,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        self.inner.read_range(level, min, max, offset, len).await
    }

    async fn write_ltx_file(
        &self,
        level: i32,
        min: TXID,
        max: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        let info = self.inner.write_ltx_file(level, min, max, data).await?;
        self.written(info).await
    }

    async fn write_ltx_file_from_file(
        &self,
        level: i32,
        min: TXID,
        max: TXID,
        file: UploadFile,
        host: LtxHost,
    ) -> Result<FileInfo> {
        self.file_writes.fetch_add(1, Ordering::SeqCst);
        let info = self
            .inner
            .write_ltx_file_from_file(level, min, max, file, host)
            .await?;
        self.written(info).await
    }

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()> {
        self.inner.delete_ltx_files(files).await
    }

    async fn delete_all(&self) -> Result<()> {
        self.inner.delete_all().await
    }
}

type Client = Counting<ObjectStoreClient>;

/// The production client over an in-memory store, so a listing takes the same
/// `list_with_offset` path as in a bucket.
fn client() -> Client {
    let config = ObjectStoreConfig {
        bucket: "test".into(),
        path: "cells/c/ltx/e1".into(),
        ..Default::default()
    };
    Counting::new(ObjectStoreClient::with_store(
        config,
        Arc::new(InMemory::new()),
    ))
}

const SOURCE_TXIDS: u64 = 60;

/// L0 rows of a real database, one per transaction. Transaction `n` leaves
/// `n - 1` rows in the table.
fn source() -> &'static [Vec<u8>] {
    static SOURCE: OnceLock<Vec<Vec<u8>>> = OnceLock::new();
    SOURCE.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let mut db = Db::open(&path).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE t (n INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        db.sync().unwrap();
        while db.pos().unwrap().txid.0 < SOURCE_TXIDS {
            conn.execute("INSERT INTO t (body) VALUES (hex(zeroblob(600)))", [])
                .unwrap();
            db.sync().unwrap();
        }
        (1..=SOURCE_TXIDS)
            .map(|txid| db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap())
            .collect()
    })
}

/// Uploads transactions `range` as single-transaction L0 rows.
async fn upload(client: &Client, range: std::ops::RangeInclusive<u64>) {
    for txid in range {
        let bytes = &source()[txid as usize - 1];
        client
            .inner
            .write_ltx_file(0, TXID(txid), TXID(txid), bytes)
            .await
            .unwrap();
    }
}

/// One round as a cell runs it: the tail moves with a successful round, and a
/// failure clears it.
async fn round<C: ReplicaClient>(
    client: &C,
    base: u64,
    max_input_bytes: u64,
    tail: &mut Option<DestinationTail>,
) -> Result<CompactionResult> {
    let result = ReplicaCompactor::new(client)
        .with_verification(true)
        .with_limits(256, max_input_bytes)
        .with_base(TXID(base))
        .with_destination_tail(*tail)
        .compact_with_progress(1)
        .await;
    *tail = result
        .as_ref()
        .ok()
        .and_then(|result| result.destination_tail);
    result
}

/// Every L1 object with its bytes.
async fn level(client: &Client) -> Vec<(u64, u64, Vec<u8>)> {
    let mut objects = Vec::new();
    for file in client.inner.ltx_files(1, TXID(0)).await.unwrap() {
        let bytes = client
            .inner
            .open_ltx_file(1, file.min_txid, file.max_txid)
            .await
            .unwrap();
        objects.push((file.min_txid.0, file.max_txid.0, bytes));
    }
    objects
}

fn ranges(objects: &[(u64, u64, Vec<u8>)]) -> Vec<(u64, u64)> {
    objects.iter().map(|(min, max, _)| (*min, *max)).collect()
}

/// A result without the object's timestamp, which the store assigns.
fn outcome(result: &Result<CompactionResult>) -> std::result::Result<String, String> {
    match result {
        Ok(result) => Ok(format!(
            "{} {:?} {:?}",
            result.covered_txid,
            result.destination_tail,
            result.output.as_ref().map(|output| (
                output.info.min_txid,
                output.info.max_txid,
                output.info.size,
                output.input_files
            ))
        )),
        Err(error) => Err(error.to_string()),
    }
}

/// Puts an L1 object whose content no listing reads.
async fn put_foreign(client: &Client, min: u64, max: u64) {
    client
        .inner
        .write_ltx_file(1, TXID(min), TXID(max), &source()[0])
        .await
        .unwrap();
}

async fn delete(client: &Client, min: u64, max: u64) {
    client
        .inner
        .delete_ltx_files(&[FileInfo {
            level: 1,
            min_txid: TXID(min),
            max_txid: TXID(max),
            ..Default::default()
        }])
        .await
        .unwrap();
}

#[tokio::test]
async fn a_round_lists_a_bounded_tail_of_a_long_level() {
    const ROUNDS: usize = 1000;
    let client = client();
    let mut tail = None;
    let mut total = Listed::default();
    let mut source_total = Listed::default();
    for index in 0..ROUNDS {
        let first = index as u64 * 2 + 1;
        for txid in [first, first + 1] {
            let bytes = single_page_row(txid);
            client
                .inner
                .write_ltx_file(0, TXID(txid), TXID(txid), &bytes)
                .await
                .unwrap();
        }
        let result = round(&client, 1, u64::MAX, &mut tail).await.unwrap();
        assert_eq!(result.covered_txid, TXID(first + 1));

        let listed = client.take(1);
        if index == 0 {
            assert_eq!(listed.full, 2, "the first round lists the whole level");
        } else {
            assert_eq!(
                listed,
                Listed {
                    calls: 2,
                    // The tail before publication, then the tail and the new
                    // object after it.
                    names: 3,
                    full: 0
                },
                "round {index}"
            );
        }
        total.calls += listed.calls;
        total.names += listed.names;
        total.full += listed.full;
        let listed = client.take(0);
        source_total.calls += listed.calls;
        source_total.names += listed.names;
        source_total.full += listed.full;
    }
    assert_eq!(level(&client).await.len(), ROUNDS);
    assert_eq!((total.calls, total.names), (2000, 2998));
    // An ordinary source always starts at the seek, so the listing behind it
    // never runs.
    assert_eq!(
        source_total,
        Listed {
            calls: ROUNDS,
            names: 2 * ROUNDS,
            full: 0
        }
    );
}

/// A minimal row for any txid. The compactor merges pages without reading the
/// database in them.
fn single_page_row(txid: u64) -> Vec<u8> {
    let header = celld_ltx::ltx::Header {
        version: celld_ltx::ltx::VERSION,
        flags: celld_ltx::ltx::HEADER_FLAG_NO_CHECKSUM,
        page_size: 512,
        commit: 1,
        min_txid: TXID(txid),
        max_txid: TXID(txid),
        ..Default::default()
    };
    celld_ltx::ltx::encode_file(&header, &[(1, vec![txid as u8; 512])], Default::default()).unwrap()
}

#[tokio::test]
async fn the_hint_changes_no_object_and_every_txid_restores() {
    let hinted = client();
    let complete = client();
    let mut tail = None;
    let mut from = 1;
    for size in [1, 4, 7, 3, 16, 2, 9, 18] {
        let through = from + size - 1;
        for client in [&hinted, &complete] {
            upload(client, from..=through).await;
        }
        let with_hint = round(&hinted, 1, u64::MAX, &mut tail).await;
        // A round without a tail takes the original complete listing.
        let without = round(&complete, 1, u64::MAX, &mut None).await;
        assert!(with_hint.is_ok());
        assert_eq!(outcome(&with_hint), outcome(&without));
        from = through + 1;
    }
    assert_eq!(from - 1, SOURCE_TXIDS);
    assert_eq!(level(&hinted).await, level(&complete).await);
    // A round without new sources reports the same tail.
    let idle = round(&hinted, 1, u64::MAX, &mut tail).await.unwrap();
    assert_eq!(idle.output, None);
    assert_eq!(
        idle.destination_tail,
        Some(DestinationTail {
            min_txid: TXID(43),
            max_txid: TXID(60)
        })
    );

    let dir = tempfile::tempdir().unwrap();
    for txid in 1..=SOURCE_TXIDS {
        let path = dir.path().join(format!("{txid}.sqlite"));
        restore(&hinted, &path, TXID(txid)).await.unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        let rows: u64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, txid - 1, "restore at {txid}");
        let check: String = conn
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(check, "ok", "restore at {txid}");
    }
}

/// Runs one round over the level that `arrange` leaves, with `hint` and
/// without one, and requires the same result, error and objects.
async fn same_as_complete<F, Fut>(
    hint: (u64, u64),
    arrange: F,
) -> std::result::Result<String, String>
where
    F: Fn(Arc<Client>) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut results = Vec::new();
    for hint in [
        Some(DestinationTail {
            min_txid: TXID(hint.0),
            max_txid: TXID(hint.1),
        }),
        None,
    ] {
        // Three verified folds, [1, 4], [5, 8] and [9, 12], and four new
        // rows behind them.
        let client = Arc::new(client());
        for from in [1, 5, 9] {
            upload(&client, from..=from + 3).await;
            round(&*client, 1, u64::MAX, &mut None).await.unwrap();
        }
        upload(&client, 13..=16).await;
        arrange(client.clone()).await;
        let mut tail = hint;
        let result = round(&*client, 1, u64::MAX, &mut tail).await;
        if result.is_err() {
            assert_eq!(tail, None);
        }
        results.push((outcome(&result), level(&client).await));
    }
    let complete = results.pop().unwrap();
    let hinted = results.pop().unwrap();
    assert_eq!(hinted.0, complete.0);
    assert_eq!(hinted.1, complete.1);
    hinted.0
}

#[tokio::test]
async fn a_wrong_hint_gives_the_complete_listing_result() {
    let untouched = |_: Arc<Client>| async {};
    // The exact tail, an older verified object, and the first object.
    for hint in [(9, 12), (5, 8), (1, 4)] {
        assert!(same_as_complete(hint, untouched).await.is_ok());
    }
    // No such object: past the end, a different maximum, a different minimum.
    for hint in [(13, 16), (100, 200), (9, 11), (9, 13), (10, 12), (0, 0)] {
        assert!(same_as_complete(hint, untouched).await.is_ok(), "{hint:?}");
    }
}

#[tokio::test]
async fn a_changed_level_gives_the_complete_listing_result() {
    // The hinted object is gone: the level ends earlier and folds again.
    let result = same_as_complete((9, 12), |client| async move {
        delete(&client, 9, 12).await;
    })
    .await;
    assert!(result.is_ok());

    // The complete level is gone.
    let result = same_as_complete((9, 12), |client| async move {
        for (min, max) in [(1, 4), (5, 8), (9, 12)] {
            delete(&client, min, max).await;
        }
    })
    .await;
    assert!(result.is_ok());

    // Another writer continued the level behind the hint.
    let result = same_as_complete((9, 12), |client| async move {
        put_foreign(&client, 13, 14).await;
    })
    .await;
    assert!(result.unwrap().contains("TXID(15)"));

    // A hole behind the hint.
    let result = same_as_complete((9, 12), |client| async move {
        put_foreign(&client, 14, 14).await;
    })
    .await;
    assert!(result.unwrap_err().contains("not contiguous"));

    // Overlaps: from inside the hinted object, and from its own minimum with
    // a lower and a higher maximum.
    for (min, max) in [(11, 14), (9, 10), (9, 14)] {
        let result = same_as_complete((9, 12), |client| async move {
            put_foreign(&client, min, max).await;
        })
        .await;
        assert!(
            result.unwrap_err().contains("not contiguous"),
            "[{min}, {max}]"
        );
    }

    // The hinted object is gone and leaves a hole.
    let result = same_as_complete((5, 8), |client| async move {
        delete(&client, 5, 8).await;
    })
    .await;
    assert!(result.unwrap_err().contains("not contiguous"));
}

#[tokio::test]
async fn a_refuted_hint_costs_one_listing_and_verifies_the_complete_level() {
    let client = client();
    let mut tail = None;
    for from in [1, 5] {
        upload(&client, from..=from + 3).await;
        round(&client, 1, u64::MAX, &mut tail).await.unwrap();
    }
    upload(&client, 9..=12).await;
    client.take(1);
    tail = Some(DestinationTail {
        min_txid: TXID(5),
        max_txid: TXID(7),
    });
    round(&client, 1, u64::MAX, &mut tail).await.unwrap();
    assert_eq!(
        client.take(1),
        Listed {
            calls: 3,
            names: 1 + 2 + 3,
            full: 2
        }
    );
}

/// Starts a round, and drops it once its object is in the store.
async fn cancel_after_write(
    client: &Client,
    base: u64,
    max_input_bytes: u64,
    tail: DestinationTail,
) {
    client.hang_after_write.store(true, Ordering::SeqCst);
    let mut tail = Some(tail);
    let round = round(client, base, max_input_bytes, &mut tail);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), round)
            .await
            .is_err(),
        "the round must still be running"
    );
    client.hang_after_write.store(false, Ordering::SeqCst);
}

#[tokio::test]
async fn a_round_continues_after_the_object_of_a_cancelled_round() {
    // A byte budget below one row sends every fold through the scratch file.
    for (max_input_bytes, folds) in [
        (u64::MAX, vec![(1, 4), (5, 8), (9, 12)]),
        (1, vec![(1, 1), (2, 2), (3, 3)]),
    ] {
        let client = client();
        let mut tail = None;
        upload(&client, 1..=4).await;
        round(&client, 1, max_input_bytes, &mut tail).await.unwrap();
        let before = tail.unwrap();

        upload(&client, 5..=8).await;
        cancel_after_write(&client, 1, max_input_bytes, before).await;
        assert_eq!(ranges(&level(&client).await), folds[..2]);

        // The cell still holds the tail from before the cancelled round.
        upload(&client, 9..=12).await;
        client.take(1);
        let result = round(&client, 1, max_input_bytes, &mut tail).await.unwrap();
        assert_eq!(result.covered_txid, TXID(folds[2].1));
        assert_eq!(ranges(&level(&client).await), folds);
        assert_eq!(
            client.take(1),
            Listed {
                calls: 2,
                // The old tail and the cancelled round's object, then the
                // latter and the new object.
                names: 4,
                full: 0
            }
        );
    }
}

#[tokio::test]
async fn an_epoch_that_continues_a_chain_uses_its_tail() {
    const BASE: u64 = 21;
    let hinted = client();
    let complete = client();
    let mut tail = None;
    for from in [BASE, BASE + 5, BASE + 10] {
        for client in [&hinted, &complete] {
            upload(client, from..=from + 4).await;
        }
        hinted.take(1);
        let with_hint = round(&hinted, BASE, u64::MAX, &mut tail).await;
        let without = round(&complete, BASE, u64::MAX, &mut None).await;
        assert!(with_hint.is_ok());
        assert_eq!(outcome(&with_hint), outcome(&without));
        assert_eq!(hinted.take(1).full, if from == BASE { 2 } else { 0 });
    }
    let objects = level(&hinted).await;
    assert_eq!(ranges(&objects), [(21, 25), (26, 30), (31, 35)]);
    assert_eq!(objects, level(&complete).await);

    // The complete listing still checks the base.
    upload(&hinted, 36..=36).await;
    let error = round(&hinted, 1, u64::MAX, &mut None).await.unwrap_err();
    assert!(error.to_string().contains("not contiguous"));
}

#[tokio::test]
async fn an_oversized_source_verifies_from_the_tail() {
    let hinted = client();
    let complete = client();
    let mut tail = None;
    for txid in 1..=6 {
        for client in [&hinted, &complete] {
            upload(client, txid..=txid).await;
        }
        hinted.take(1);
        let with_hint = round(&hinted, 1, 1, &mut tail).await;
        let without = round(&complete, 1, 1, &mut None).await;
        assert!(with_hint.is_ok());
        assert_eq!(outcome(&with_hint), outcome(&without));
        let listed = hinted.take(1);
        if txid > 1 {
            assert_eq!(
                listed,
                Listed {
                    calls: 2,
                    names: 3,
                    full: 0
                }
            );
        }
    }
    assert_eq!(hinted.file_writes.load(Ordering::SeqCst), 6);
    assert_eq!(level(&hinted).await, level(&complete).await);
}

struct Rows(std::ops::RangeInclusive<u64>);

impl BundleFetcher for Rows {
    fn rows<'a>(&'a self) -> Pin<Box<dyn Future<Output = Result<Vec<LocatedRow>>> + Send + 'a>> {
        Box::pin(async move {
            Ok(self
                .0
                .clone()
                .map(|txid| LocatedRow {
                    source: "bundle".into(),
                    row: celld_ltx::bundle::BundleRow {
                        cell: "c".into(),
                        cell_epoch: 1,
                        txid,
                        offset: 0,
                        len: source()[txid as usize - 1].len() as u64,
                    },
                })
                .collect())
        })
    }

    fn fetch<'a>(
        &'a self,
        located: &'a LocatedRow,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move { Ok(source()[located.row.txid as usize - 1].clone()) })
    }
}

#[tokio::test]
async fn bundle_rows_never_enter_the_destination_listing() {
    let client = Arc::new(client());
    let mut tail = None;
    for (index, rows) in [1..=4, 5..=8, 9..=12].into_iter().enumerate() {
        // Every row lives only in a bundle, and each round lists L1 with the
        // tail while the same rows are visible at L0.
        let overlay = BundleOverlayClient::new(Shared(client.clone()), Some(Arc::new(Rows(rows))));
        round(&overlay, 1, u64::MAX, &mut tail).await.unwrap();
        let listed = client.take(1);
        if index > 0 {
            assert_eq!(
                listed,
                Listed {
                    calls: 2,
                    names: 3,
                    full: 0
                }
            );
        }
        assert_eq!(client.take(0).full, 0);
    }
    assert_eq!(ranges(&level(&client).await), [(1, 4), (5, 8), (9, 12)]);
}

/// The overlay owns its client, and the test still reads the counters.
struct Shared(Arc<Client>);

#[async_trait]
impl ReplicaClient for Shared {
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>> {
        self.0.ltx_files(level, seek).await
    }
    async fn open_ltx_file(&self, level: i32, min: TXID, max: TXID) -> Result<Vec<u8>> {
        self.0.open_ltx_file(level, min, max).await
    }
    async fn write_ltx_file(
        &self,
        level: i32,
        min: TXID,
        max: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        self.0.write_ltx_file(level, min, max, data).await
    }
    async fn delete_ltx_files(&self, _: &[FileInfo]) -> Result<()> {
        Err(Error::Other("a compactor never deletes".into()))
    }
    async fn delete_all(&self) -> Result<()> {
        Err(Error::Other("a compactor never deletes".into()))
    }
}
