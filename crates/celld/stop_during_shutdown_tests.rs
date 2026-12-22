//! A stop that shutdown overtakes must not report a stream as stopped unless
//! the bucket holds the stream. The core releases the owner record of a cell
//! whose eviction finished, and the next owner restores from the bucket alone.

// The tests drive the real file system outside the execution domain.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::facet_streams::FacetStreams;
use crate::ltx_replication::Replication;
use crate::runtime::{RuntimeManager, StopMode};
use std::future::Future;
use std::sync::LazyLock;

const ROOT: &str = "Room:a";
const EPOCH: u64 = 1;
const EVICT: StopMode = StopMode::Evict {
    preserve_local: false,
    abandon: None,
};

fn run(test: impl Future<Output = ()>) {
    static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        asyncrt::set_host_handle(runtime.handle().clone());
        runtime
    });
    RUNTIME.block_on(test);
}

/// A resident root with one facet. Each has a write that no bucket holds.
struct Node {
    _directory: tempfile::TempDir,
    replication: Replication,
    facets: FacetStreams,
    facet: String,
}

impl Node {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let bucket = crate::bucket::Bucket::open_dev(&directory.path().join("bucket")).unwrap();
        let watch = directory.path().join("node");
        let replication = Replication::start(bucket, &watch, None, String::new(), None).unwrap();
        let spec = celld_logic::RestoreSpec {
            epoch: EPOCH,
            fresh: true,
            took_over: false,
            resume_local: false,
            prior: None,
        };
        let facets = FacetStreams::default();
        facets.register(ROOT, &spec);
        let (root_path, ..) = replication.restore(ROOT, &spec, true).await.unwrap();
        let ltx = replication.ltx();
        let names = ["facet".to_string()];
        let (facet_path, _) = facets
            .open(
                Some(&replication),
                |cell, epoch| ltx.db_path(cell, epoch),
                ROOT,
                EPOCH,
                &names,
            )
            .await
            .unwrap();
        for path in [root_path, facet_path] {
            rusqlite::Connection::open(path)
                .unwrap()
                .execute_batch("CREATE TABLE kept (value); INSERT INTO kept VALUES (1);")
                .unwrap();
        }
        Self {
            _directory: directory,
            replication,
            facets,
            facet: crate::engine_api::facet_cell(ROOT, &names),
        }
    }

    fn ltx(&self) -> Arc<LtxRepl> {
        self.replication.ltx()
    }

    async fn stop(&self, mode: &StopMode) -> anyhow::Result<()> {
        RuntimeManager::stop_streams(&self.replication, &self.facets, ROOT, EPOCH, mode).await
    }

    /// Take the handles as a stop does at its deadline, and close them as a
    /// complete shutdown does.
    async fn shut_down(&self, close: bool) {
        self.ltx().shutdown_local_fallback();
        if close {
            let close = self.ltx().start_close_local_replicas();
            close.expect("replicas are open").await.unwrap();
        }
    }
}

#[test]
fn a_stop_without_shutdown_proves_the_root_and_its_facet() {
    run(async {
        for mode in [EVICT, StopMode::Rebase] {
            let node = Node::start().await;
            node.stop(&mode).await.unwrap();
            assert!(node.ltx().epoch_replicated(ROOT, EPOCH).await);
            assert!(node.ltx().epoch_replicated(&node.facet, EPOCH).await);
        }
    });
}

#[test]
fn a_stop_fails_after_shutdown_took_the_root() {
    run(async {
        for mode in [EVICT, StopMode::Rebase] {
            for close in [false, true] {
                let node = Node::start().await;
                node.shut_down(close).await;
                assert!(node.stop(&mode).await.is_err(), "closed: {close}");
                assert!(!node.ltx().epoch_replicated(ROOT, EPOCH).await);
            }
        }
    });
}

/// The complete shutdown can also take the active handles by itself.
#[test]
fn a_stop_fails_after_the_final_close_took_the_root() {
    run(async {
        let node = Node::start().await;
        let close = node.ltx().start_close_local_replicas();
        close.expect("replicas are open").await.unwrap();
        assert!(node.stop(&EVICT).await.is_err());
    });
}

#[test]
fn a_stop_does_not_finish_after_shutdown_took_a_facet() {
    run(async {
        let node = Node::start().await;
        let root = node.ltx().evict(ROOT, EPOCH, false, None).await;
        root.unwrap();
        node.shut_down(true).await;
        // The stop retries a facet until the process exits.
        let stop = asyncrt::timeout(Duration::from_millis(500), node.stop(&EVICT)).await;
        assert!(stop.is_err(), "the facet was not proved");
        assert!(!node.ltx().epoch_replicated(&node.facet, EPOCH).await);
    });
}

#[test]
fn a_retry_after_a_finished_stop_succeeds_after_shutdown() {
    run(async {
        let node = Node::start().await;
        for stream in [ROOT, &node.facet] {
            let proved = node.ltx().evict(stream, EPOCH, false, None).await;
            proved.unwrap();
        }
        node.shut_down(false).await;
        node.stop(&EVICT).await.unwrap();
    });
}

/// Shutdown takes the root while its eviction waits to capture the database.
async fn overtake_an_eviction(close_first: bool) -> (Node, anyhow::Result<()>) {
    let node = Node::start().await;
    let ltx = node.ltx();
    let key = (ROOT.to_string(), EPOCH);
    let handle = ltx.cells.lock().unwrap().get(&key).unwrap().clone();
    let (locked, is_locked) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let mut replica = handle.replica.lock().unwrap();
        locked.send(()).unwrap();
        released.recv().unwrap();
        if close_first {
            drop(replica.take());
        }
    });
    is_locked.recv().unwrap();
    let eviction = tokio::spawn({
        let ltx = ltx.clone();
        async move { ltx.evict(ROOT, EPOCH, false, None).await.map(|_| ()) }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!eviction.is_finished());
    node.shut_down(false).await;
    release.send(()).unwrap();
    holder.join().unwrap();
    let result = eviction.await.unwrap();
    (node, result)
}

#[test]
fn an_overtaken_eviction_finishes_only_with_its_proof() {
    run(async {
        let (node, result) = overtake_an_eviction(true).await;
        assert!(result.is_err(), "the database closed before the capture");
        assert!(!node.ltx().epoch_replicated(ROOT, EPOCH).await);

        let (node, result) = overtake_an_eviction(false).await;
        result.unwrap();
        assert!(node.ltx().epoch_replicated(ROOT, EPOCH).await);
    });
}

/// Make the snapshot of the root fail: checkpoint its rows into the database
/// file, and then cut the file. The L0 files still hold every row.
async fn break_the_snapshot(node: &Node) {
    let ltx = node.ltx();
    let path = ltx.db_path(ROOT, EPOCH);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE big (value); INSERT INTO big VALUES (randomblob(4000000));")
        .unwrap();
    let key = (ROOT.to_string(), EPOCH);
    let handle = ltx.cells.lock().unwrap().get(&key).unwrap().clone();
    let mut replica = handle.replica.lock().unwrap();
    let db = replica.as_mut().unwrap().db_mut().unwrap();
    db.sync().unwrap();
    db.sync().unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    assert!(file.metadata().unwrap().len() > 4_000_000);
    file.set_len(1_000_000).unwrap();
    assert!(db.snapshot_to_writer(&mut Vec::new()).is_err());
}

#[test]
fn an_eviction_without_a_snapshot_proves_its_l0_chain() {
    run(async {
        let node = Node::start().await;
        break_the_snapshot(&node).await;
        let artifact = node.ltx().evict(ROOT, EPOCH, true, None).await.unwrap();
        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        let kept = node.ltx().db_path(ROOT, EPOCH).with_extension("evicted");
        assert!(!kept.exists(), "the next activation would open a cut file");

        let restored = node.ltx().restore_snapshot(ROOT).await.unwrap().unwrap();
        let kept: i64 = rusqlite::Connection::open(restored.path())
            .unwrap()
            .query_row("SELECT sum(length(value)) FROM big", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, 4_000_000);
    });
}

#[test]
fn an_eviction_without_a_snapshot_or_an_l0_chain_fails() {
    run(async {
        let node = Node::start().await;
        break_the_snapshot(&node).await;
        let database = node.ltx().db_path(ROOT, EPOCH);
        let l0 = Db::meta_path_for_path(&database).join("ltx/0");
        let mut files: Vec<_> = std::fs::read_dir(l0)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        files.sort();
        assert!(files.len() > 1, "the capture position needs the last file");
        std::fs::remove_file(&files[0]).unwrap();
        for _ in 0..2 {
            assert!(node.ltx().evict(ROOT, EPOCH, false, None).await.is_err());
        }
        assert!(node.ltx().needs_stop(ROOT, EPOCH, true));
    });
}
