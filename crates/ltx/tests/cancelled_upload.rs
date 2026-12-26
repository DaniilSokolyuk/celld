// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The store of the test runs outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A deadline drops an upload between two parts. The store keeps the parts of
//! an upload that nobody ends, so the client has to abort it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use celld_ltx::client::ReplicaClient;
use celld_ltx::object_store::{self, memory::InMemory, path::Path, ObjectStore};
use celld_ltx::{ObjectStoreClient, ObjectStoreConfig, TXID};
use futures_util::stream::BoxStream;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result, UploadPart,
};

/// A store whose second part of an upload takes 200 milliseconds.
#[derive(Debug, Default)]
struct Store {
    inner: InMemory,
    counts: Arc<Counts>,
}

#[derive(Debug, Default)]
struct Counts {
    begun: AtomicUsize,
    aborted: AtomicUsize,
    /// Parts that landed after the abort, which the store would keep.
    late: AtomicUsize,
    parts: AtomicUsize,
    completed: AtomicUsize,
    /// The error of a completion.
    refuses: Mutex<Option<&'static str>>,
}

#[derive(Debug)]
struct Upload(Arc<Counts>);

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, _: PutPayload) -> UploadPart {
        let counts = self.0.clone();
        // The store finishes a request that has reached it.
        let request = tokio::spawn(async move {
            if counts.parts.fetch_add(1, Ordering::SeqCst) == 1 {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            counts
                .late
                .fetch_add(counts.aborted.load(Ordering::SeqCst), Ordering::SeqCst);
        });
        Box::pin(async move {
            request.await.unwrap();
            Ok(())
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.0.completed.fetch_add(1, Ordering::SeqCst);
        match *self.0.refuses.lock().unwrap() {
            None => Ok(PutResult {
                e_tag: None,
                version: None,
            }),
            Some(why) => Err(object_store::Error::Generic {
                store: "test",
                source: why.into(),
            }),
        }
    }

    async fn abort(&mut self) -> Result<()> {
        self.0.aborted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a store with a slow part")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, at: &Path, body: PutPayload, how: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(at, body, how).await
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.counts.begun.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Upload(self.counts.clone())))
    }

    async fn get_opts(&self, at: &Path, how: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(at, how).await
    }

    async fn delete(&self, at: &Path) -> Result<()> {
        self.inner.delete(at).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn twelve_mib() -> Vec<u8> {
    let header = celld_ltx::ltx::Header {
        min_txid: TXID(1),
        max_txid: TXID(1),
        ..Default::default()
    };
    let mut data = header.marshal().to_vec();
    data.resize(12 << 20, 0);
    data
}

/// The store puts the object together when the deadline comes. An abort would take the
/// parts away that it is reading, so the completion goes on to its end. Only one that the
/// store refused is aborted, and not one that it did not answer.
#[tokio::test]
async fn a_completion_that_a_deadline_cuts_goes_on() {
    let no_answer = celld_ltx::client::object_store::NO_ANSWER_TO_A_COMPLETION;
    for (cut, refuses, aborts) in [
        (true, None, 0),
        (true, Some("no space"), 1),
        (false, Some("no space"), 1),
        (true, Some(no_answer), 0),
        (false, Some(no_answer), 0),
    ] {
        let store = Store::default();
        let counts = store.counts.clone();
        *counts.refuses.lock().unwrap() = refuses;
        let client = ObjectStoreClient::with_store(ObjectStoreConfig::default(), Arc::new(store));
        let data = twelve_mib();
        let upload = client.write_ltx_file(0, TXID(1), TXID(1), &data);
        // The slow part takes 200 ms, and so does the completion after it.
        let limit = Duration::from_millis(if cut { 300 } else { 10_000 });
        let ended = tokio::time::timeout(limit, upload).await;
        assert_eq!(ended.is_err(), cut, "{refuses:?}");
        if let Ok(ended) = ended {
            assert!(ended.is_err());
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        let seen = |count: &AtomicUsize| count.load(Ordering::SeqCst);
        assert_eq!(seen(&counts.completed), 1, "{cut} {refuses:?}");
        assert_eq!(seen(&counts.aborted), aborts, "{cut} {refuses:?}");
    }
}

#[tokio::test]
async fn an_upload_that_a_deadline_cuts_is_aborted_after_its_part() {
    let store = Store::default();
    let counts = store.counts.clone();
    let client = ObjectStoreClient::with_store(ObjectStoreConfig::default(), Arc::new(store));
    let data = twelve_mib();
    let upload = client.write_ltx_file(0, TXID(1), TXID(1), &data);
    let cut = tokio::time::timeout(Duration::from_millis(100), upload).await;
    assert!(cut.is_err());
    assert_eq!(counts.begun.load(Ordering::SeqCst), 1);
    assert_eq!(counts.parts.load(Ordering::SeqCst), 2);

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(counts.aborted.load(Ordering::SeqCst), 1);
    assert_eq!(counts.late.load(Ordering::SeqCst), 0);
}
