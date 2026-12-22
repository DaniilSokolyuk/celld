// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Recovery of a dead session's log, over a local bucket and real follower
//! stores that a test takes down, brings back, or moves to another address.

use super::*;
use crate::ownership_store::{BucketOwnership, NodeLeaseWire, NodeLogWire};

/// `asyncrt::set_host_handle` runs once per process, so the tests share one
/// runtime.
fn run<F: std::future::Future>(future: F) -> F::Output {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            crate::asyncrt::set_host_handle(runtime.handle().clone());
            runtime
        })
        .block_on(future)
}

/// What listens where: the follower routes a booting node already serves
/// while it recovers its own predecessor.
#[derive(Default)]
struct Network(Mutex<BTreeMap<String, (String, Arc<FollowerStore>)>>);

impl LogTransport for Network {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let listening = self.0.lock().unwrap().get(addr).cloned();
            let (name, store) = listening.ok_or_else(|| anyhow!("connection refused: {addr}"))?;
            anyhow::ensure!(name == node, "{addr} is {name}, not {node}");
            let answer = match path {
                "/peer/log/seal" => {
                    serde_json::to_vec(&store.seal(&serde_json::from_slice(&body)?).await?)?
                }
                "/peer/log/tail" => {
                    let request: TailWireReq = serde_json::from_slice(&body)?;
                    request.encode_response(&store.tail(&request.request).await?)?
                }
                other => anyhow::bail!("unexpected {other}"),
            };
            Ok(answer.into())
        })
    }
}

struct Fleet {
    root: tempfile::TempDir,
    bucket: Arc<Bucket>,
    network: Arc<Network>,
}

impl Fleet {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bucket = Arc::new(Bucket::open_dev(&root.path().join("bucket.sqlite")).unwrap());
        Fleet {
            root,
            bucket,
            network: Arc::default(),
        }
    }

    fn disk(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    /// A process of `node` over the data directory `disk`, listening at `addr`.
    fn listen(&self, node: &str, disk: &str, addr: &str) -> Arc<FollowerStore> {
        let store = Arc::new(FollowerStore::new(
            &self.disk(disk),
            Some(self.bucket.clone()),
            node,
        ));
        self.network
            .0
            .lock()
            .unwrap()
            .insert(addr.into(), (node.into(), store.clone()));
        store
    }

    fn manager(&self, session: &str) -> NodeLogManager {
        let node = split_node(session);
        let database = self.disk("bucket.sqlite").display().to_string();
        let ltx = crate::ltx_repl::LtxRepl::start(
            &self.disk(&format!("cells-{node}")),
            crate::bucket::StorageBackend::Local,
            database,
            String::new(),
            None,
            "test".into(),
            None,
        )
        .unwrap();
        NodeLogManager::new_with_log_transport(
            session,
            self.bucket.clone(),
            Arc::new(OwnLog {
                ownership: Arc::new(BucketOwnership::new(
                    (*self.bucket).clone(),
                    (*self.bucket).clone(),
                    node.into(),
                    String::new(),
                )),
                nudge: Box::new(|| {}),
                write_lock: tokio::sync::Mutex::new(()),
            }),
            Arc::new(ltx),
            self.network.clone(),
            celld_logic::log_evict::EvictionPolicy::default(),
        )
    }

    /// A lease that expired long before any grace, with an open log that
    /// acknowledged writes on `ensemble` alone.
    async fn dead_lease(&self, session: &str, addr: &str, ensemble: &[&str]) {
        let (node, generation) = session.split_once('/').unwrap();
        let log = (!ensemble.is_empty()).then(|| NodeLogWire {
            state: "open".into(),
            epoch: 1,
            ensemble: ensemble.iter().map(ToString::to_string).collect(),
            tiered: 0,
            may_have_fleet_acks: true,
            claimant: None,
            claimed_ms: None,
        });
        let lease = NodeLeaseWire {
            node: node.into(),
            expires_ms: 1,
            addr: addr.into(),
            probe_public_key: String::new(),
            peer_protocol: 0,
            paced_handoff: false,
            generation: generation.into(),
            log,
            load: Default::default(),
        };
        let body = serde_json::to_vec(&lease).unwrap();
        self.bucket.put(&lease_key(node), body).await.unwrap();
    }

    /// Move the published expiry of a node's lease.
    async fn expire(&self, node: &str, expires_ms: u64) {
        let (bytes, _) = self.bucket.get(&lease_key(node)).await.unwrap().unwrap();
        let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
        lease.expires_ms = expires_ms;
        let body = serde_json::to_vec(&lease).unwrap();
        self.bucket.put(&lease_key(node), body).await.unwrap();
    }

    /// A bundle of `session` that holds these rows of `cell` at epoch 1.
    async fn bundle(&self, session: &str, cell: &str, txids: &[u64]) {
        let rows: Vec<_> = txids
            .iter()
            .map(|txid| celld_ltx::bundle::BundleEntry {
                cell: cell.into(),
                cell_epoch: 1,
                txid: *txid,
                bytes: row(*txid, *txid),
            })
            .collect();
        self.bucket
            .put(
                &format!("log/{session}/bundle/e1-00000001.ltxb"),
                celld_ltx::bundle::encode(&rows).unwrap(),
            )
            .await
            .unwrap();
    }

    async fn keys(&self, prefix: &str) -> Vec<String> {
        let mut keys: Vec<String> = self
            .bucket
            .list(prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect();
        keys.sort();
        keys
    }

    async fn bundles(&self, session: &str) -> usize {
        let prefix = format!("log/{session}/bundle/");
        self.keys(&prefix).await.len()
    }

    async fn losses(&self) -> Vec<String> {
        let mut keys = self.keys("log/").await;
        keys.retain(|key| key.ends_with(".loss.json"));
        keys
    }

    async fn sealed(&self, node: &str) -> bool {
        let folded = read_record(&self.bucket, node).await.unwrap().unwrap();
        folded.record.state == LogState::Sealed
    }
}

fn split_node(session: &str) -> &str {
    session.split_once('/').unwrap().0
}

/// An LTX file that holds no page, which is enough for its name and header.
fn row(min: u64, max: u64) -> Vec<u8> {
    celld_ltx::ltx::Header {
        min_txid: celld_ltx::TXID(min),
        max_txid: celld_ltx::TXID(max),
        ..Default::default()
    }
    .marshal()
    .to_vec()
}

fn ltx_key(cell: &str, min: u64, max: u64) -> String {
    format!("cells/{cell}/ltx/e1/0000/{min:016x}-{max:016x}.ltx")
}

impl Fleet {
    /// Objects of `cell` that another node wrote: this process does not
    /// remember them.
    async fn foreign(&self, cell: &str, ranges: &[(u64, u64)]) {
        for (min, max) in ranges {
            self.bucket
                .put(&ltx_key(cell, *min, *max), row(*min, *max))
                .await
                .unwrap();
        }
    }

    /// The txid that a restore of the cell's epoch 1 reaches.
    async fn restorable(&self, cell: &str) -> Result<u64, String> {
        let client = celld_ltx::ObjectStoreClient::with_store(
            celld_ltx::ObjectStoreConfig {
                path: format!("cells/{cell}/ltx/e1"),
                ..Default::default()
            },
            Arc::new(crate::local_store::LocalStore::open(self.disk("bucket.sqlite")).unwrap()),
        );
        let plan = celld_ltx::replica::calc_restore_plan(&client, celld_ltx::TXID(0)).await;
        plan.map(|files| files.last().unwrap().max_txid.0)
            .map_err(|error| error.to_string())
    }
}

fn gathered(cell: &str, txids: &[u64]) -> BTreeMap<(String, u64, u64), Vec<u8>> {
    txids
        .iter()
        .map(|&txid| ((cell.to_string(), 1, txid), row(txid, txid)))
        .collect()
}

/// A follower whose pod was replaced never answers again: its name and its
/// disk are gone. Recovery then declares the loss and still folds what the
/// bucket holds, here every row.
#[test]
fn a_replaced_follower_does_not_hold_back_the_bundles() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        let stranger = fleet.manager("n2/g1");

        stranger.ensure_recovered(Some("n0")).await.unwrap();

        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// The dead-node sweep deletes the lease record of a follower that never
/// opened a log, so a replaced pod can leave none. Its grace counts from the
/// dead session's own expiry, which no attempt and no restart moves.
#[test]
fn a_follower_without_a_lease_record_is_given_up_after_the_grace() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["gone"]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        let expiry = crate::ownership_store::now_ms() - 1_000;
        fleet.expire("n0", expiry).await;

        // Each manager is a restart of the node that recovers.
        for session in ["n2/g1", "n2/g2"] {
            let node = fleet.manager(session);
            let error = node.ensure_recovered(Some("n0")).await.unwrap_err();
            assert!(error.to_string().contains("undecided"), "{error:#}");
        }
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.keys("cells/c/").await, [""; 0]);
        let folded = read_record(&fleet.bucket, "n0").await.unwrap().unwrap();
        assert_eq!(folded.wire.expires_ms, expiry);

        // The grace is over, for a process that never saw it begin.
        fleet.expire("n0", expiry - 20_000).await;
        let node = fleet.manager("n2/g3");
        node.ensure_recovered(Some("n0")).await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

#[test]
fn a_follower_whose_lease_record_cannot_be_read_is_never_given_up() {
    run(async {
        let fleet = Fleet::new();
        // Both sessions expired decades ago. One follower is absent, and the
        // other's record is there but unreadable.
        fleet.dead_lease("n0/g1", "n0:1", &["gone", "n1"]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        fleet
            .bucket
            .put(&lease_key("n1"), b"not json".to_vec())
            .await
            .unwrap();

        let node = fleet.manager("n2/g1");
        let error = node.ensure_recovered(Some("n0")).await.unwrap_err();
        assert!(
            error.to_string().contains("1 member(s) undecided"),
            "{error:#}"
        );
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// A declared loss can leave rows past the lost ones. A restore refuses an
/// epoch whose files skip a txid, so uploading them would take the whole
/// cell down for good.
#[test]
fn a_cell_stays_restorable_after_a_loss_inside_its_chain() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle("n0/g1", "c", &[1, 2, 5, 6]).await;
        fleet.listen("n1", "empty", "n1:1");

        fleet.manager("n0/g2").recover_self().await.unwrap();

        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

#[test]
fn recovery_uploads_only_rows_that_continue_the_chain() {
    run(async {
        let fleet = Fleet::new();
        let manager = fleet.manager("n0/g1");
        let upload = |cell, txids: &[u64]| manager.upload_gathered(gathered(cell, txids), None);

        // This node remembers the chain through 2, and another node has
        // uploaded 3-4 since: 5 and 6 are no hole.
        assert_eq!(upload("a", &[1, 2]).await.unwrap(), 2);
        fleet.foreign("a", &[(3, 4)]).await;
        assert_eq!(upload("a", &[5, 6]).await.unwrap(), 2);
        assert_eq!(fleet.restorable("a").await, Ok(6));

        // An orphan past a hole covers nothing: 3 and 4 fill the hole.
        fleet.foreign("b", &[(1, 2), (5, 6)]).await;
        assert_eq!(upload("b", &[3, 4]).await.unwrap(), 2);
        assert_eq!(fleet.restorable("b").await, Ok(6));

        // A paged epoch opens with a marker after its cut, not at txid 1.
        fleet.foreign("p", &[(101, 101)]).await;
        assert_eq!(upload("p", &[102, 103]).await.unwrap(), 2);
        fleet.foreign("q", &[(101, 101), (102, 104)]).await;
        assert_eq!(upload("q", &[103, 104, 105]).await.unwrap(), 1);
    });
}

/// Rows past a hole are discarded only under a loss that their session
/// recorded, and the recovery's progress record does not call them covered.
#[test]
fn a_hole_without_a_recorded_loss_discards_nothing() {
    run(async {
        let fleet = Fleet::new();
        let manager = fleet.manager("n0/g1");
        fleet.foreign("c", &[(1, 2)]).await;
        for other in ["log/n0/g10.e1.loss.json", "log/n1/g1.e1.loss.json"] {
            fleet.bucket.put(other, b"{}".to_vec()).await.unwrap();
        }
        let error = manager
            .upload_gathered(gathered("c", &[3, 5, 6]), None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("recorded no loss"), "{error:#}");
        assert_eq!(fleet.keys("cells/c/").await, [ltx_key("c", 1, 2)]);

        let chain = manager
            .ltx
            .chain_rows("c", 1, vec![(3, row(3, 3)), (5, row(5, 5))])
            .await
            .unwrap();
        assert_eq!(chain.through, 3);

        fleet
            .bucket
            .put("log/n0/g1.e1.loss.json", b"{}".to_vec())
            .await
            .unwrap();
        let uploaded = manager
            .upload_gathered(gathered("c", &[3, 5, 6]), None)
            .await
            .unwrap();
        assert_eq!(uploaded, 1);
        assert_eq!(fleet.restorable("c").await, Ok(3));
    });
}

/// A deleted lease record leaves the session's objects behind. A takeover of
/// its cells then records the loss, once, and leaves the objects alone.
#[test]
fn a_deleted_lease_with_surviving_objects_is_a_recorded_loss() {
    run(async {
        let fleet = Fleet::new();
        let stranger = fleet.manager("n2/g1");
        // Loss records and the objects of another name are no session of n0.
        fleet.bundle("n00/g1", "c", &[1]).await;
        for key in ["log/n0/g0.e1.loss.json", "log/n0/g0.bundle-x.loss.json"] {
            fleet.bucket.put(key, b"{}".to_vec()).await.unwrap();
        }
        let before = fleet.losses().await;
        stranger.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.losses().await, before);

        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        stranger.ensure_recovered(Some("n0")).await.unwrap();
        let first = fleet.bucket.get("log/n0/g1.loss.json").await.unwrap();
        let first = first.expect("the loss is recorded").0;
        stranger.ensure_recovered(Some("n0")).await.unwrap();
        let again = fleet.bucket.get("log/n0/g1.loss.json").await.unwrap();
        assert_eq!(first, again.unwrap().0);
        assert_eq!(fleet.bundles("n0/g1").await, 1);

        // A lease that exists, here without a log, is nobody's loss.
        fleet.dead_lease("n3/g2", "n3:1", &[]).await;
        fleet.bundle("n3/g1", "c", &[1]).await;
        stranger.ensure_recovered(Some("n3")).await.unwrap();
        assert_eq!(
            fleet.keys("log/n3/").await,
            ["log/n3/g1/bundle/e1-00000001.ltxb"]
        );
    });
}

/// The next boot under the same name deletes the bundles of generations that
/// were recovered. One whose lease was deleted never was.
#[test]
fn a_boot_after_a_deleted_lease_keeps_the_unrecovered_bundles() {
    run(async {
        let fleet = Fleet::new();
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        fleet.manager("n0/g2").recover_self().await.unwrap();
        assert_eq!(fleet.losses().await, ["log/n0/g1.loss.json"]);
        assert_eq!(fleet.bundles("n0/g1").await, 1);

        // g2 installed its lease and wrote bundles, then stopped cleanly.
        // Its successor deletes those and still keeps the lost ones.
        fleet.dead_lease("n0/g2", "n0:1", &[]).await;
        fleet.bundle("n0/g2", "c", &[3]).await;
        fleet.manager("n0/g3").recover_self().await.unwrap();
        assert_eq!(fleet.bundles("n0/g2").await, 0);
        assert_eq!(fleet.bundles("n0/g1").await, 1);
        assert_eq!(fleet.losses().await, ["log/n0/g1.loss.json"]);
    });
}
